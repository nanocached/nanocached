//! A discovery and several nodes in one process, under a paused clock.
//!
//! The cluster bugs that need a particular ordering of independent events
//! (a join's `M` against the previous join's forwarding window, a write
//! landing between a ring change and the next heartbeat) are reproduced
//! here by choosing when each event happens, instead of by running the
//! Docker membership matrix and hoping it hits the window. A scenario
//! takes well under a second.
//!
//! What it is: the real `server::run` and the real discovery `run`, over
//! loopback TCP, with the clock moved only by `run_for`. What it is not:
//! an SDK (the "client" is raw `S`/`G` commands), TLS, or a replacement
//! for the matrix.
//!
//! Time is manual on purpose. Under `start_paused` alone the clock jumps
//! whenever the runtime is idle, which includes every wait for a loopback
//! read, so the point where a node adopts a new ring moves from run to run.
//! `spin` keeps the runtime busy so the clock stands still, and `settle`
//! lets in-flight I/O land before the next step. `SETTLE_YIELDS` is an
//! empirical bound, not a proof of quiescence: if a scenario ever flakes,
//! the fix is an in-memory transport, not a bigger number.
//!
//! A node is given its name and a shutdown request by the test
//! (`server::RunHooks`), so which keys it owns is the same on every run and
//! one node of several can be asked to leave. Assertions are still stated
//! over "the keys this node owns in this ring", not over fixed key names.

#[path = "bin/nanocached-discovery.rs"]
#[allow(dead_code, unused_imports)]
mod discovery;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use nanocached::infra::read_line_bounded;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::server::{
    self, ConnectionLimits, HeartbeatConfig, Observed, Observer, RunHooks, SimGates,
};

/// A task that is always ready keeps the runtime from ever being idle, so
/// the paused clock never auto-advances while real loopback I/O is in
/// flight; time then moves only through `run_for`.
fn spin() -> JoinHandle<()> {
    tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    })
}

const SETTLE_YIELDS: usize = 300;

async fn settle() {
    for _ in 0..SETTLE_YIELDS {
        tokio::task::yield_now().await;
    }
}

async fn run_for(total: Duration) {
    let step = Duration::from_millis(250);
    let mut done = Duration::ZERO;
    while done < total {
        tokio::time::advance(step).await;
        settle().await;
        done += step;
    }
}

/// A loopback port that stays bound from the moment a test picks it until the
/// node or discovery that will serve it takes the listener over. Picking a
/// port by binding `:0` and dropping the listener leaves a window in which
/// another test process, or an outgoing connection's local port, can be
/// handed the same number, and the later bind fails with `AddrInUse`.
struct Port {
    number: u16,
    listener: Option<std::net::TcpListener>,
}

impl Port {
    fn reserve() -> Port {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let number = listener.local_addr().unwrap().port();
        Port {
            number,
            listener: Some(listener),
        }
    }

    /// The bound listener, for a tokio server; call it inside the runtime.
    /// Only once per port.
    fn take_listener(&mut self) -> TcpListener {
        let listener = self.listener.take().expect("port already handed over");
        listener.set_nonblocking(true).unwrap();
        TcpListener::from_std(listener).unwrap()
    }
}

/// The point of `Port`: from `reserve` until the server takes the listener,
/// no one else can bind the number, which a dropped `:0` listener does not
/// guarantee.
#[test]
fn a_reserved_port_cannot_be_bound_by_anyone_else() {
    let port = Port::reserve();
    let err = std::net::TcpListener::bind(("127.0.0.1", port.number)).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
}

fn start_discovery(port: &mut Port, liveness: Duration) -> JoinHandle<()> {
    start_discovery_with(port, liveness, liveness, discovery::Observer::default())
}

/// `start_discovery` with a startup grace of its own.
fn start_discovery_with(
    port: &mut Port,
    liveness: Duration,
    startup_grace: Duration,
    observer: discovery::Observer,
) -> JoinHandle<()> {
    let listener = port.take_listener();
    tokio::spawn(async move {
        let r = discovery::run_on_listener(
            listener,
            liveness,
            startup_grace,
            2,
            None,
            None,
            None,
            None,
            observer,
        )
        .await;
        eprintln!("discovery ended: {r:?}");
    })
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
    Node(String, Observed),
    Discovery(discovery::Observed),
    Harness(Step),
}

#[derive(Clone, Debug, PartialEq)]
enum Step {
    Start,
    Write {
        delete: bool,
        value: String,
        to: Vec<String>,
    },
    Reply {
        node: String,
        line: String,
    },
    Clear {
        to: Vec<String>,
    },
    Kill(String),
    Silence(String),
    Heard(String),
    End,
}

impl Event {
    fn restated_by(&self, later: &Event) -> Option<bool> {
        match (self, later) {
            (Event::Node(n, Observed::View { .. }), Event::Node(m, Observed::View { .. }))
                if n == m =>
            {
                Some(self == later)
            }
            (
                Event::Discovery(discovery::Observed::Published { members: a, .. }),
                Event::Discovery(discovery::Observed::Published { members: b, .. }),
            ) => Some(a == b),
            _ => None,
        }
    }
}

#[derive(Clone, Default)]
struct Events(Arc<std::sync::Mutex<Vec<Event>>>);

impl Events {
    fn push(&self, event: Event) {
        let mut log = self.0.lock().unwrap();
        if log
            .iter()
            .rev()
            .find_map(|earlier| earlier.restated_by(&event))
            != Some(true)
        {
            log.push(event);
        }
    }

    fn node(&self, name: &str, keys: &[&str]) -> Observer {
        let events = self.clone();
        let name = name.to_string();
        Observer {
            keys: keys
                .iter()
                .map(|key| Bytes::copy_from_slice(key.as_bytes()))
                .collect(),
            sink: Some(Arc::new(move |observed| {
                events.push(Event::Node(name.clone(), observed));
            })),
        }
    }

    fn discovery(&self) -> discovery::Observer {
        let events = self.clone();
        discovery::Observer(Some(Arc::new(move |observed| {
            events.push(Event::Discovery(observed));
        })))
    }

    fn take(&self) -> Vec<Event> {
        std::mem::take(&mut self.0.lock().unwrap())
    }

    fn step(&self, step: Step) {
        self.push(Event::Harness(step));
    }
}

/// A node running in this process: abort it to kill it, `leave` to ask it to
/// shut down the way SIGTERM would (a decommission, then exit).
struct Node {
    handle: JoinHandle<()>,
    leave: Arc<Notify>,
    /// Hold points inside the node — see `server::SimGates`.
    gates: Arc<SimGates>,
    /// When it was started: its heartbeats fall every 5 s from here.
    started: tokio::time::Instant,
}

impl Node {
    fn abort(&self) {
        self.handle.abort();
    }
}

fn start_node(port: &mut Port, discovery_port: u16, name: Option<&str>) -> Node {
    start_node_with(port, &[discovery_port], name)
}

/// `start_node` with several discovery replicas, the first the primary.
fn start_node_with(port: &mut Port, discovery_ports: &[u16], name: Option<&str>) -> Node {
    start_node_gated(
        port,
        discovery_ports,
        name,
        Arc::new(SimGates::default()),
        Observer::default(),
    )
}

/// `start_node_with` on hold points made before the node starts, so a
/// scenario can hold one of them from the moment it is running.
fn start_node_gated(
    port: &mut Port,
    discovery_ports: &[u16],
    name: Option<&str>,
    gates: Arc<SimGates>,
    observer: Observer,
) -> Node {
    let discovery_addrs: Vec<String> = discovery_ports
        .iter()
        .map(|port| format!("127.0.0.1:{port}"))
        .collect();
    let listener = port.take_listener();
    let port = port.number;
    let leave = Arc::new(Notify::new());
    let signal = Arc::clone(&leave);
    let node_gates = Arc::clone(&gates);
    let name = name.map(str::to_string);
    let handle = tokio::spawn(async move {
        let address = format!("127.0.0.1:{port}");
        let heartbeat = HeartbeatConfig {
            discovery_addrs,
            port,
            interval: Duration::from_secs(5),
            auth_secret: None,
            tls_connector: None,
        };
        // The first request is the one a test makes; any later one (a
        // second signal while draining) never comes.
        let mut first = true;
        let hooks = RunHooks {
            shutdown: Box::new(move || {
                if std::mem::take(&mut first) {
                    let signal = Arc::clone(&signal);
                    Box::pin(async move {
                        signal.notified().await;
                        Ok(())
                    })
                } else {
                    Box::pin(std::future::pending())
                }
            }),
            node_name: name,
            listener: Some(listener),
            gates: node_gates,
            observer,
        };
        let r = server::run_with_hooks(
            &address,
            Some(heartbeat),
            None,
            None,
            64 << 20,
            None,
            Duration::from_secs(25),
            ConnectionLimits::default(),
            Vec::new(),
            hooks,
        )
        .await;
        eprintln!("node {port} ended: {r:?}");
    });
    Node {
        handle,
        leave,
        gates,
        started: tokio::time::Instant::now(),
    }
}

/// How long a helper below may wait for its peer, in real time.
const REAL_TIME_LIMIT: Duration = Duration::from_secs(60);

/// Panics if `fut` has not finished within `limit` of real time. The test
/// clock is paused and only moves through `run_for`, so a deadline on it
/// never fires while a peer sits silent and `spin()` keeps the runtime
/// busy: the test would hang at full CPU instead of failing. The watchdog
/// is a plain thread, which the paused clock cannot hold back, and it ends
/// as soon as `fut` does.
async fn within_real_time<T>(
    limit: Duration,
    what: &str,
    fut: impl std::future::Future<Output = T>,
) -> T {
    use std::sync::atomic::AtomicBool;

    let (expired, expiry) = tokio::sync::oneshot::channel::<()>();
    let finished = Arc::new(AtomicBool::new(false));
    let watchdog = {
        let finished = Arc::clone(&finished);
        std::thread::spawn(move || {
            let end = std::time::Instant::now() + limit;
            while !finished.load(Ordering::SeqCst) {
                let left = end.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    let _ = expired.send(());
                    return;
                }
                std::thread::park_timeout(left);
            }
        })
    };
    let out = tokio::select! {
        out = fut => Some(out),
        _ = expiry => None,
    };
    finished.store(true, Ordering::SeqCst);
    watchdog.thread().unpark();
    out.unwrap_or_else(|| panic!("{what}: no answer within {limit:?} of real time"))
}

/// One line, without its newline. Bounded like every other reader here
/// (`clippy.toml` rejects `read_line`); the deadline is far away because
/// the test clock only moves through `run_for` — see `within_real_time`
/// for the bound that does hold.
async fn line_of<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> String {
    let mut line = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3600);
    read_line_bounded(reader, 1 << 16, deadline, &mut line)
        .await
        .unwrap();
    String::from_utf8_lossy(&line).trim_end().to_string()
}

async fn roster(discovery_port: u16) -> Vec<(String, String)> {
    within_real_time(REAL_TIME_LIMIT, "roster", roster_unbounded(discovery_port)).await
}

async fn roster_unbounded(discovery_port: u16) -> Vec<(String, String)> {
    let mut s = TcpStream::connect(("127.0.0.1", discovery_port))
        .await
        .unwrap();
    s.write_all(b"L\n").await.unwrap();
    let mut r = BufReader::new(s);
    let header = line_of(&mut r).await;
    let count: usize = header.split_whitespace().nth(1).unwrap().parse().unwrap();
    let mut out = Vec::new();
    for _ in 0..count {
        let h = line_of(&mut r).await;
        let mut it = h.split_whitespace().map(|v| v.parse::<usize>().unwrap());
        let (nl, al) = (it.next().unwrap(), it.next().unwrap());
        let mut buf = vec![0u8; nl + al + 1];
        r.read_exact(&mut buf).await.unwrap();
        out.push((
            String::from_utf8_lossy(&buf[..nl]).into_owned(),
            String::from_utf8_lossy(&buf[nl..nl + al]).into_owned(),
        ));
    }
    out
}

async fn raw_line(port: u16, request: &[u8]) -> (String, Vec<u8>) {
    within_real_time(
        REAL_TIME_LIMIT,
        "raw_line",
        raw_line_unbounded(port, request),
    )
    .await
}

async fn raw_line_unbounded(port: u16, request: &[u8]) -> (String, Vec<u8>) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    s.write_all(request).await.unwrap();
    let mut r = BufReader::new(s);
    let line = line_of(&mut r).await;
    let mut body = Vec::new();
    if let Some(n) = line
        .strip_prefix("V ")
        .and_then(|n| n.trim().parse::<usize>().ok())
    {
        body = vec![0u8; n];
        r.read_exact(&mut body).await.unwrap();
    }
    (line, body)
}

async fn raw_set(port: u16, key: &str, value: &str) -> String {
    let req = format!("S {} {}\n{}{}", key.len(), value.len(), key, value);
    raw_line(port, req.as_bytes()).await.0
}

async fn raw_get(port: u16, key: &str) -> (String, Vec<u8>) {
    let req = format!("G {}\n{}", key.len(), key);
    raw_line(port, req.as_bytes()).await
}

/// What one run of the #564 scenario saw.
#[derive(Debug)]
struct Outcome {
    accepted: usize,
    b_should_have: usize,
    b_lacks: usize,
}

/// #564: a second join's M must not revoke the first confirmed joiner's
/// forwarding. A client that does not know B writes to A alone, `write_at`
/// after C starts (inside C's forwarding window).
async fn scenario_564(write_at: Duration) -> Outcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let d = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let roster_ab = roster(dport).await;
    assert_eq!(roster_ab.len(), 2, "A and B are members: {roster_ab:?}");
    let name_of = |roster: &[(String, String)], port: u16| {
        roster
            .iter()
            .find(|(_, addr)| addr.ends_with(&format!(":{port}")))
            .map(|(n, _)| n.clone())
            .unwrap()
    };
    let (name_a, name_b) = (name_of(&roster_ab, a), name_of(&roster_ab, b));

    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(write_at).await;
    let mut accepted_keys = Vec::new();
    for i in 0..60 {
        let key = format!("k{i}");
        if raw_set(a, &key, "v").await == "S" {
            accepted_keys.push(key);
        }
    }
    run_for(Duration::from_secs(2)).await;
    let roster_abc = roster(dport).await;
    assert_eq!(
        roster_abc.len(),
        3,
        "A, B and C are members: {roster_abc:?}"
    );
    let c_name = name_of(&roster_abc, c);
    let ring3 = HashRing::new(vec![name_a, name_b.clone(), c_name]);
    let mut out = Outcome {
        accepted: accepted_keys.len(),
        b_should_have: 0,
        b_lacks: 0,
    };
    for key in &accepted_keys {
        let owners = ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
        if owners.contains(&name_b.as_str()) {
            out.b_should_have += 1;
            if !raw_get(b, key).await.0.starts_with('V') {
                out.b_lacks += 1;
            }
        }
    }
    d.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    out
}

/// A peer that accepts and then says nothing used to hang the test at full
/// CPU: the 3600 s deadline of `line_of` is on the paused clock, which only
/// `run_for` moves.
#[tokio::test(flavor = "current_thread", start_paused = true)]
#[should_panic(expected = "no answer within")]
async fn a_silent_peer_fails_a_helper_in_real_time_instead_of_hanging() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _silent_peer = tokio::spawn(async move {
        let _held = listener.accept().await;
        std::future::pending::<()>().await;
    });
    let _spin = spin();
    within_real_time(
        Duration::from_secs(1),
        "raw_line",
        raw_line_unbounded(port, b"G 1\nk"),
    )
    .await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_second_join_does_not_cut_off_the_first_joiners_forwarding() {
    let _spin = spin();
    let out = scenario_564(Duration::from_secs(1)).await;
    eprintln!("{out:?}");
    assert!(
        out.accepted > 0 && out.b_should_have > 0,
        "nothing to check: {out:?}"
    );
    assert_eq!(out.b_lacks, 0, "B never received writes it owns: {out:?}");
}

/// Sweep of one event against another: when, relative to C starting, the
/// stale client writes. Prints one line per offset and the rate.
#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore]
async fn sweep_564_write_offset() {
    let _spin = spin();
    let started = std::time::Instant::now();
    let mut runs = 0;
    for ms in (0..=8000).step_by(500) {
        let one = std::time::Instant::now();
        let out = scenario_564(Duration::from_millis(ms)).await;
        runs += 1;
        eprintln!("write_at +{ms:>4} ms: {out:?}  ({:?})", one.elapsed());
        assert_eq!(
            out.b_lacks, 0,
            "writes B owns never reached it at +{ms} ms: {out:?}"
        );
    }
    eprintln!("{runs} runs in {:?}", started.elapsed());
}

/// What one run of the touch scenario saw.
#[derive(Debug)]
struct TouchOutcome {
    keys: usize,
    b_held_before: usize,
    a_held_after: usize,
    b_held_after: usize,
}

/// A touch that reaches only the old owner while its forwarding window for a
/// confirmed joiner is open must reach the joiner too: its copy came from the
/// handoff with the long TTL the key was written with, and nothing else
/// tells it the TTL was shortened. A stale client (one that does not know
/// B) shortens every key's TTL on A alone; after that TTL, no copy is left.
async fn scenario_touch_during_a_join(touch_at: Duration) -> TouchOutcome {
    let mut dp = Port::reserve();
    let (mut pa, mut pb) = (Port::reserve(), Port::reserve());
    let (dport, a, b) = (dp.number, pa.number, pb.number);
    let d = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let keys: Vec<String> = (0..20).map(|i| format!("t{i}")).collect();
    for key in &keys {
        let req = format!("S {} 1 1000\n{key}v", key.len());
        assert_eq!(raw_line(a, req.as_bytes()).await.0, "S");
    }
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    assert_eq!(roster(dport).await.len(), 2, "A and B are members");
    run_for(touch_at).await;

    let mut out = TouchOutcome {
        keys: keys.len(),
        b_held_before: 0,
        a_held_after: 0,
        b_held_after: 0,
    };
    for key in &keys {
        if raw_get(b, key).await.0.starts_with('V') {
            out.b_held_before += 1;
        }
        let req = format!("t 0 {} 10\n{key}", key.len());
        assert_eq!(raw_line(a, req.as_bytes()).await.0, "S", "{key}");
    }
    run_for(Duration::from_secs(12)).await;
    for key in &keys {
        if raw_get(a, key).await.0.starts_with('V') {
            out.a_held_after += 1;
        }
        if raw_get(b, key).await.0.starts_with('V') {
            out.b_held_after += 1;
        }
    }
    d.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_touch_on_the_old_owner_reaches_the_joiner_inside_the_forwarding_window() {
    let _spin = spin();
    let out = scenario_touch_during_a_join(Duration::from_secs(1)).await;
    eprintln!("{out:?}");
    assert_eq!(
        out.b_held_before, out.keys,
        "nothing to check, B did not hold the keys: {out:?}"
    );
    assert_eq!(
        out.a_held_after, 0,
        "the touch did not shorten A's TTL: {out:?}"
    );
    assert_eq!(
        out.b_held_after, 0,
        "B kept the long TTL it was handed: {out:?}"
    );
}

/// #571: a joiner that is promoted and then leaves before its senders'
/// next heartbeat ack is never in a roster they see, so its handoff slot
/// stays unconfirmed. The sender must still learn that it is gone and stop
/// forwarding to its address. Returns how many connections reached B's old
/// address from the senders afterwards: a socket listens where B was.
async fn scenario_571(gap: Duration) -> usize {
    let mut dp = Port::reserve();
    let (mut pa, mut pb) = (Port::reserve(), Port::reserve());
    let (dport, a, b) = (dp.number, pa.number, pb.number);
    let d = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    // Promoted once discovery lists it.
    let mut waited = Duration::ZERO;
    while roster(dport).await.len() < 2 {
        assert!(waited < Duration::from_secs(30), "B was never promoted");
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
    run_for(gap).await;
    nb.leave.notify_one();
    let mut waited = Duration::ZERO;
    while !nb.handle.is_finished() {
        assert!(waited < Duration::from_secs(90), "B never finished leaving");
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }

    // Whoever still dials B's address now reaches this listener.
    let attempts = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind(("127.0.0.1", b)).await.unwrap();
    let counter = Arc::clone(&attempts);
    let watcher = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((conn, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            held.push(conn);
        }
    });
    // Writes to A for as long as a forgotten forwarding window would last.
    for second in 0..75 {
        for i in 0..10 {
            raw_set(a, &format!("w{second}-{i}"), "v").await;
        }
        run_for(Duration::from_secs(1)).await;
    }
    watcher.abort();
    d.abort();
    na.abort();
    attempts.load(Ordering::SeqCst)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_joiner_that_left_within_a_heartbeat_is_no_longer_forwarded_to() {
    let _spin = spin();
    let attempts = scenario_571(Duration::from_secs(1)).await;
    assert_eq!(attempts, 0, "the sender kept dialling the departed joiner");
}

/// What one run of the lingering-across-a-departed-joiner scenario saw.
#[derive(Debug)]
struct LingeringOutcome {
    accepted: usize,
    b_lacks: usize,
}

/// A slot dropped because its joiner left before the sender saw it in a
/// roster (#571) must keep the forwarding window of the joiner before it.
/// B joins A; while A's window for B is open, C joins, is promoted and
/// leaves within a heartbeat, so A drops C's slot. Writes a client sends A
/// alone after that must still reach B, which owns every key with R=2.
async fn scenario_lingering_after_a_departed_joiner() -> LingeringOutcome {
    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b) = (dp.number, pa.number, pb.number);
    let d = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(10)).await;
    assert_eq!(roster(dport).await.len(), 2, "A and B are members");

    let nc = start_node(&mut pc, dport, Some("node-c"));
    let mut waited = Duration::ZERO;
    while roster(dport).await.len() < 3 {
        assert!(waited < Duration::from_secs(30), "C was never promoted");
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
    run_for(Duration::from_secs(1)).await;
    nc.leave.notify_one();
    let mut waited = Duration::ZERO;
    while !nc.handle.is_finished() {
        assert!(waited < Duration::from_secs(90), "C never finished leaving");
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
    run_for(Duration::from_secs(6)).await;

    let mut accepted_keys = Vec::new();
    for i in 0..60 {
        let key = format!("l{i}");
        if raw_set(a, &key, "v").await == "S" {
            accepted_keys.push(key);
        }
    }
    run_for(Duration::from_secs(2)).await;
    let mut out = LingeringOutcome {
        accepted: accepted_keys.len(),
        b_lacks: 0,
    };
    for key in &accepted_keys {
        if !raw_get(b, key).await.0.starts_with('V') {
            out.b_lacks += 1;
        }
    }
    d.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_slot_dropped_for_a_departed_joiner_keeps_the_earlier_joiners_forwarding() {
    let _spin = spin();
    let out = scenario_lingering_after_a_departed_joiner().await;
    eprintln!("{out:?}");
    assert!(out.accepted > 0, "nothing to check: {out:?}");
    assert_eq!(out.b_lacks, 0, "B never received writes sent to A: {out:?}");
}

/// The gap between B's promotion and its leave, against the 5 s heartbeat.
#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore]
async fn sweep_571_leave_gap() {
    let _spin = spin();
    let mut dialled = Vec::new();
    for ms in [0, 1000, 2000, 3000, 4000, 5000, 6000, 8000] {
        let one = std::time::Instant::now();
        let attempts = scenario_571(Duration::from_millis(ms)).await;
        eprintln!(
            "leave +{ms:>4} ms after promotion: {attempts} dials ({:?})",
            one.elapsed()
        );
        if attempts > 0 {
            dialled.push(ms);
        }
    }
    assert!(
        dialled.is_empty(),
        "dials to the departed joiner after a gap of {dialled:?} ms"
    );
}

/// One connection per node, reused across requests. A connection per
/// request (`raw_line`) ran the scenarios below out of ephemeral ports: each
/// makes a few thousand requests, and several run at once, so the sockets
/// in TIME_WAIT outnumbered the ports and a connect failed. The node closes
/// a connection that sat idle while the clock was moved, so a request that
/// finds its connection gone dials once more.
struct Client {
    conns: std::collections::HashMap<u16, BufReader<TcpStream>>,
}

enum Reply {
    Line(String, Vec<u8>),
    NotSent(std::io::Error),
    Lost,
}

impl Client {
    fn new() -> Client {
        Client {
            conns: std::collections::HashMap::new(),
        }
    }

    async fn request(&mut self, port: u16, req: &[u8]) -> (String, Vec<u8>) {
        for _ in 0..2 {
            match self.attempt(port, req).await {
                Reply::Line(line, body) => return (line, body),
                Reply::NotSent(e) => panic!("connect to {port}: {e}"),
                Reply::Lost => {}
            }
        }
        panic!("no reply from {port} on a fresh connection either");
    }

    async fn attempt(&mut self, port: u16, req: &[u8]) -> Reply {
        let conn = match self.conns.entry(port) {
            std::collections::hash_map::Entry::Occupied(conn) => conn.into_mut(),
            std::collections::hash_map::Entry::Vacant(slot) => {
                match within_real_time(
                    REAL_TIME_LIMIT,
                    "connect",
                    TcpStream::connect(("127.0.0.1", port)),
                )
                .await
                {
                    Ok(stream) => slot.insert(BufReader::new(stream)),
                    Err(e) => return Reply::NotSent(e),
                }
            }
        };
        match within_real_time(REAL_TIME_LIMIT, "request", Self::exchange(conn, req)).await {
            Ok((line, body)) => Reply::Line(line, body),
            Err(_) => {
                self.conns.remove(&port);
                Reply::Lost
            }
        }
    }

    async fn exchange(
        conn: &mut BufReader<TcpStream>,
        req: &[u8],
    ) -> std::io::Result<(String, Vec<u8>)> {
        conn.get_mut().write_all(req).await?;
        let mut line = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3600);
        read_line_bounded(conn, 1 << 16, deadline, &mut line).await?;
        if line.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "closed",
            ));
        }
        let line = String::from_utf8_lossy(&line).trim_end().to_string();
        let mut body = Vec::new();
        // `V <len> [ttl]` and an increment's `I <len> [ttl]` carry a body.
        if let Some(n) = line
            .strip_prefix("V ")
            .or_else(|| line.strip_prefix("I "))
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|n| n.parse::<usize>().ok())
        {
            body = vec![0u8; n];
            conn.read_exact(&mut body).await?;
        }
        Ok((line, body))
    }

    async fn set(&mut self, port: u16, key: &str, value: &str) -> String {
        let req = format!("S {} {}\n{key}{value}", key.len(), value.len());
        self.request(port, req.as_bytes()).await.0
    }

    /// Whether `port` answers the key with a value.
    async fn holds(&mut self, port: u16, key: &str) -> bool {
        let req = format!("G {}\n{key}", key.len());
        self.request(port, req.as_bytes()).await.0.starts_with('V')
    }

    /// The value `port` answers the key with, if it holds one.
    async fn value(&mut self, port: u16, key: &str) -> Option<String> {
        let req = format!("G {}\n{key}", key.len());
        let (line, body) = self.request(port, req.as_bytes()).await;
        line.starts_with('V')
            .then(|| String::from_utf8_lossy(&body).into_owned())
    }

    /// `i` by `delta` in the default namespace: the new value, or the reply
    /// line if it is not `I`.
    async fn incr(&mut self, port: u16, key: &str, delta: i64) -> Result<i64, String> {
        let req = format!("i 0 {} {delta}\n{key}", key.len());
        let (line, body) = self.request(port, req.as_bytes()).await;
        if line.starts_with("I ") {
            Ok(String::from_utf8_lossy(&body).parse().unwrap())
        } else {
            Err(line)
        }
    }

    /// `k` in the default namespace, conditioned on the digest of
    /// `expected`: `S` if it stored `value`, `N` if the key held something
    /// else, or the reply line.
    async fn cas(&mut self, port: u16, key: &str, expected: &str, value: &str) -> String {
        let digest: String = crate::cache::content_digest(expected.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let req = format!("k 0 {} {} {digest}\n{key}{value}", key.len(), value.len());
        self.request(port, req.as_bytes()).await.0
    }

    /// `s` in namespace `ns`.
    async fn set_in(&mut self, port: u16, ns: &str, key: &str, value: &str) -> String {
        let req = format!(
            "s {} {} {}\n{ns}{key}{value}",
            ns.len(),
            key.len(),
            value.len()
        );
        self.request(port, req.as_bytes()).await.0
    }

    /// The value `port` answers `key` in namespace `ns` with, if any.
    async fn value_in(&mut self, port: u16, ns: &str, key: &str) -> Option<String> {
        let req = format!("g {} {}\n{ns}{key}", ns.len(), key.len());
        let (line, body) = self.request(port, req.as_bytes()).await;
        line.starts_with('V')
            .then(|| String::from_utf8_lossy(&body).into_owned())
    }

    /// `c`: clears namespace `ns` on `port`.
    async fn clear(&mut self, port: u16, ns: &str) -> String {
        let req = format!("c {}\n{ns}", ns.len());
        self.request(port, req.as_bytes()).await.0
    }

    async fn delete(&mut self, port: u16, key: &str) -> String {
        let req = format!("D {}\n{key}", key.len());
        self.request(port, req.as_bytes()).await.0
    }

    /// `t` with a TTL (0 expires the key at once), or without one to
    /// remove the key's TTL.
    async fn touch(&mut self, port: u16, key: &str, ttl: Option<u64>) -> String {
        let req = match ttl {
            Some(ttl) => format!("t 0 {} {ttl}\n{key}", key.len()),
            None => format!("t 0 {}\n{key}", key.len()),
        };
        self.request(port, req.as_bytes()).await.0
    }
}

/// A node's name in a roster, by the port it listens on.
fn name_at(roster: &[(String, String)], port: u16) -> String {
    roster
        .iter()
        .find(|(_, addr)| addr.ends_with(&format!(":{port}")))
        .map(|(name, _)| name.clone())
        .unwrap_or_else(|| panic!("no member listens on {port}: {roster:?}"))
}

/// Runs until `node` has exited, moving the clock a step at a time.
async fn run_until_gone(node: &Node, what: &str) {
    let mut waited = Duration::ZERO;
    while !node.handle.is_finished() {
        assert!(
            waited < Duration::from_secs(90),
            "{what} never finished leaving"
        );
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
}

/// Runs until discovery lists `members` nodes.
async fn run_until_members(dport: u16, members: usize) {
    let mut waited = Duration::ZERO;
    while roster(dport).await.len() != members {
        assert!(
            waited < Duration::from_secs(30),
            "discovery never listed {members} members"
        );
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
}

/// What one run of the #970 scenario saw.
#[derive(Debug)]
struct ReclaimOutcome {
    /// Keys a joiner D took from X while A stayed an owner: A's leave gives
    /// them back to X. Half are expired, half deleted.
    keys: usize,
    x_held_before_the_join: usize,
    /// Keys X still answers with a value after A has left: the dead copy
    /// the join displaced, revived by the leave.
    x_revived: usize,
    /// Keys the joiner D still answers with a value: it was told to expire
    /// or delete them, so none should.
    d_kept: usize,
}

/// #970: a key deleted or expired while a former owner still holds the dead
/// copy a join took from it came back when a leave made that node an owner
/// again before the sweep had removed the copy. A, B, C hold keys; D joins
/// and displaces X (B or C) from the keys A and X owned; the client expires
/// or deletes those keys on their owners under the new ring (D and A), and
/// A leaves at once — before the sweep after the join's confirmation — so
/// X owns the keys again. The sweep must let X's dead copies go: D saw the
/// expiry, nothing legitimately brings the keys back.
async fn scenario_970() -> ReclaimOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c, d) = (dp.number, pa.number, pb.number, pc.number, pd.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let (name_a, name_b, name_c) = (
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    );
    let port_of = |name: &str| -> u16 {
        [(&name_a, a), (&name_b, b), (&name_c, c)]
            .into_iter()
            .find(|(n, _)| n.as_str() == name)
            .map(|(_, port)| port)
            .unwrap()
    };
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    // Every key to both of its owners, as a replicating client writes.
    let keys: Vec<String> = (0..300).map(|i| format!("r{i}")).collect();
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            assert_eq!(
                client.set(port_of(owner), key, "v1").await,
                "S",
                "{key} on {owner}"
            );
        }
    }
    // Past the bootstrap joins' forwarding windows (60 s): a write from here
    // on is not forwarded to anyone.
    run_for(Duration::from_secs(70)).await;
    // What each owner holds before the join: once a join is confirmed, a
    // displaced owner answers `W` for the keys it took, whatever it still
    // holds, and the join fence confirms it at once.
    let mut held = std::collections::HashSet::new();
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            if client.holds(port_of(owner), key).await {
                held.insert((key.clone(), port_of(owner)));
            }
        }
    }

    // B and C learn of D's join from their heartbeats, as before the join
    // fence: confirmed by D's `K` at its promotion, they would sweep their
    // dead copies before A's leave, and the scenario would not reach the
    // leave that gives the keys back. D lets its writes through after the
    // fence's bound.
    nb.gates.close_window.hold();
    nc.gates.close_window.hold();
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_until_members(dport, 4).await;
    run_for(Duration::from_millis(2100)).await;
    let roster4 = roster(dport).await;
    let name_d = name_at(&roster4, d);
    let ring4 = HashRing::new(vec![
        name_a.clone(),
        name_b.clone(),
        name_c.clone(),
        name_d.clone(),
    ]);
    let ring_bcd = HashRing::new(vec![name_b.clone(), name_c.clone(), name_d.clone()]);
    // The keys this scenario is about: X (B or C) owned them with A, D took
    // them from X (A stays), and without A they are X's again.
    let mut chosen: Vec<(String, u16)> = Vec::new();
    for key in &keys {
        let k = Key::unnamespaced(Bytes::from(key.clone()));
        let before = ring3.owners(&k, 2);
        let after = ring4.owners(&k, 2);
        let Some(x) = before.iter().find(|n| **n != name_a).copied() else {
            continue;
        };
        if !before.contains(&name_a.as_str())
            || !after.contains(&name_d.as_str())
            || !after.contains(&name_a.as_str())
            || !ring_bcd.owners(&k, 2).contains(&x)
        {
            continue;
        }
        chosen.push((key.clone(), port_of(x)));
    }
    let mut out = ReclaimOutcome {
        keys: chosen.len(),
        x_held_before_the_join: 0,
        x_revived: 0,
        d_kept: 0,
    };
    for (key, x) in &chosen {
        if held.contains(&(key.clone(), *x)) {
            out.x_held_before_the_join += 1;
        }
    }
    // Expire half, delete half, on the owners under the published ring (D
    // and A), then A leaves at once: no clock step in between, as a
    // decommission a second after a join.
    for (i, (key, _)) in chosen.iter().enumerate() {
        for port in [d, a] {
            let reply = if i % 2 == 0 {
                client.touch(port, key, Some(0)).await
            } else {
                client.delete(port, key).await
            };
            assert!(reply == "S" || reply == "D", "{key}: {reply}");
        }
    }
    na.leave.notify_one();
    run_until_gone(&na, "A").await;
    run_until_members(dport, 3).await;
    // Past the next heartbeat (5 s) and the sweep it triggers, and past the
    // 120 s reclaim grace, so whatever X holds now is what it keeps.
    run_for(Duration::from_secs(130)).await;
    for (key, x) in &chosen {
        if client.holds(*x, key).await {
            out.x_revived += 1;
        }
        if client.holds(d, key).await {
            out.d_kept += 1;
        }
    }
    disc.abort();
    for node in [nb, nc, nd] {
        node.abort();
    }
    out
}

/// What one run of the #973 scenario saw.
#[derive(Debug)]
struct WindowOutcome {
    /// Keys A and C owned: C's eviction promotes B (A's window then
    /// mirrors writes to B), D's join displaces B, D's eviction gives
    /// them back to B.
    keys: usize,
    /// Of those, the keys D took, how many B held once the eviction's
    /// copies had landed (before D joined).
    b_held_after_the_eviction: usize,
    /// Keys B does not hold once it owns them again and the TTL a touch
    /// gave them in A's window has passed: the mirrored touch revived B's
    /// dead copy with that TTL, the TTL's removal never reached it, and
    /// the stale copy refused A's re-replication.
    b_missing: usize,
    a_missing: usize,
}

/// #973: the forwarding window of a re-replication pass mirrored a write to
/// the owners the pass had promoted, by the ring it was computed with. A
/// join adopted inside the window took the key from one of them; the
/// mirrored write revived its dead copy, which no later write reached, and
/// an eviction that made it an owner again had it refuse the fresh copy.
/// A, B, C hold keys; C is evicted (A's pass promotes B and opens A's
/// window); D joins inside the window and displaces B; a touch gives the
/// keys a TTL on their owners (A and D); after the window closes the TTL
/// is removed on them; D is evicted; past the TTL, B must hold the keys.
async fn scenario_973() -> WindowOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c, d) = (dp.number, pa.number, pb.number, pc.number, pd.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let (name_a, name_b, name_c) = (
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    );
    let port_of = |name: &str| -> u16 {
        [(&name_a, a), (&name_b, b), (&name_c, c)]
            .into_iter()
            .find(|(n, _)| n.as_str() == name)
            .map(|(_, port)| port)
            .unwrap()
    };
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let keys: Vec<String> = (0..300).map(|i| format!("w{i}")).collect();
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            assert_eq!(
                client.set(port_of(owner), key, "v1").await,
                "S",
                "{key} on {owner}"
            );
        }
    }
    run_for(Duration::from_secs(70)).await;

    // C dies; its eviction promotes B for the keys A and C owned, by A's
    // re-replication pass, whose forwarding window is open for 60 s.
    nc.abort();
    run_until_members(dport, 2).await;
    let chosen: Vec<String> = keys
        .iter()
        .filter(|key| {
            let owners = ring3.owners(&Key::unnamespaced(Bytes::from((*key).clone())), 2);
            owners.contains(&name_a.as_str()) && owners.contains(&name_c.as_str())
        })
        .cloned()
        .collect();
    let mut out = WindowOutcome {
        keys: 0,
        b_held_after_the_eviction: 0,
        b_missing: 0,
        a_missing: 0,
    };
    // A adopts the two-member ring at its next heartbeat and runs the
    // pass; wait for every promoted copy to land on B.
    let mut waited = Duration::ZERO;
    let mut held_on_b = std::collections::HashSet::new();
    loop {
        held_on_b.clear();
        for key in &chosen {
            if client.holds(b, key).await {
                held_on_b.insert(key.clone());
            }
        }
        if held_on_b.len() == chosen.len() {
            break;
        }
        assert!(
            waited < Duration::from_secs(15),
            "B holds {} of the {} promoted keys after {waited:?}, the rest never landed",
            held_on_b.len(),
            chosen.len()
        );
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }

    // D joins inside A's window.
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_until_members(dport, 3).await;
    let name_d = name_at(&roster(dport).await, d);
    let ring_abd = HashRing::new(vec![name_a.clone(), name_b.clone(), name_d.clone()]);
    // The keys D took from B while A stayed: under the published ring their
    // owners are A and D, and A's window still names B.
    let chosen: Vec<String> = chosen
        .into_iter()
        .filter(|key| {
            let owners = ring_abd.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            owners.contains(&name_a.as_str()) && owners.contains(&name_d.as_str())
        })
        .collect();
    out.keys = chosen.len();
    // Counted over the narrowed list: the keys the rest of the scenario is
    // about, and so the ones B must have held for it to prove anything.
    out.b_held_after_the_eviction = chosen.iter().filter(|key| held_on_b.contains(*key)).count();
    run_for(Duration::from_secs(5)).await;
    // A client with the published ring gives every key a TTL ...
    for key in &chosen {
        for port in [a, d] {
            assert_eq!(client.touch(port, key, Some(100)).await, "S", "{key}");
        }
    }
    // ... and, once A's window has closed, removes it again.
    run_for(Duration::from_secs(61)).await;
    for key in &chosen {
        for port in [a, d] {
            assert_eq!(client.touch(port, key, None).await, "S", "{key}");
        }
    }
    // D dies: B owns the keys again, and A's pass offers it a fresh copy.
    nd.abort();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(40)).await;
    for key in &chosen {
        if !client.holds(b, key).await {
            out.b_missing += 1;
        }
        if !client.holds(a, key).await {
            out.a_missing += 1;
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_in_a_re_replication_window_is_not_mirrored_to_a_node_a_later_join_displaced() {
    let _spin = spin();
    let out = scenario_973().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.b_held_after_the_eviction, out.keys,
        "B was not promoted for every key the scenario checks: {out:?}"
    );
    assert_eq!(out.a_missing, 0, "A lost keys it owned throughout: {out:?}");
    assert_eq!(
        out.b_missing, 0,
        "B holds a stale copy a window write revived, or none at all: {out:?}"
    );
}

/// What one run of the #975 (third mechanism) scenario saw.
#[derive(Debug)]
struct LeaverRelayOutcome {
    /// Keys S and E2 owned: E2's eviction promotes L, so S's window names
    /// L; L's leave makes E the owner in its place.
    keys: usize,
    e_held_after_the_drain: usize,
    /// Keys the entrant E still holds after the client expired them on S
    /// while S's window relayed the expiry to the leaving L: L must pass
    /// it on to E, although the value it carries is the one L already had.
    e_kept: usize,
    s_kept: usize,
}

/// #975, third mechanism: an expiry that reached a decommissioning node as a
/// forwarded handoff — a touch with a TTL of 0, relayed through a window —
/// was not passed on to the node's entrant, because a handoff that leaves
/// the value as it was did not count as a change. A, B, C, E2 hold keys;
/// E2 is evicted, promoting L (= C) for the keys S (A or B) and E2 owned and
/// opening S's window toward L; L leaves; once its drain has handed the keys
/// to E (the other of A and B), a client that still routes by the old ring
/// expires the keys on S alone; S's window carries the expiry to L, and L
/// must relay it to E.
async fn scenario_975_leaver_relay() -> LeaverRelayOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pe) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c, e2) = (dp.number, pa.number, pb.number, pc.number, pe.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    // A's and B's heartbeats fall at the same phase of the 5 s interval
    // (B starts a whole number of intervals later): the moment the leave
    // below is asked for is chosen against it.
    let heartbeat_phase = tokio::time::Instant::now();
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let ne = start_node(&mut pe, dport, Some("node-e"));
    run_for(Duration::from_secs(25)).await;
    let roster4 = roster(dport).await;
    assert_eq!(roster4.len(), 4, "A, B, C and E2 are members: {roster4:?}");
    let (name_a, name_b, name_c, name_e) = (
        name_at(&roster4, a),
        name_at(&roster4, b),
        name_at(&roster4, c),
        name_at(&roster4, e2),
    );
    let port_of = |name: &str| -> u16 {
        [(&name_a, a), (&name_b, b), (&name_c, c), (&name_e, e2)]
            .into_iter()
            .find(|(n, _)| n.as_str() == name)
            .map(|(_, port)| port)
            .unwrap()
    };
    let ring4 = HashRing::new(vec![
        name_a.clone(),
        name_b.clone(),
        name_c.clone(),
        name_e.clone(),
    ]);
    let ring_abc = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let keys: Vec<String> = (0..400).map(|i| format!("l{i}")).collect();
    for key in &keys {
        for owner in ring4.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            assert_eq!(
                client.set(port_of(owner), key, "v1").await,
                "S",
                "{key} on {owner}"
            );
        }
    }
    run_for(Duration::from_secs(70)).await;

    // (key, S, E): S and E2 owned the key; without E2 it is S's and C's,
    // so S's pass promotes C and S's window names C; without C it is S's
    // and E's.
    let chosen: Vec<(String, u16, u16)> = keys
        .iter()
        .filter_map(|key| {
            let k = Key::unnamespaced(Bytes::from(key.clone()));
            let before = ring4.owners(&k, 2);
            let after = ring_abc.owners(&k, 2);
            let s = *before.iter().find(|n| **n == name_a || **n == name_b)?;
            (before.contains(&name_e.as_str())
                && after.contains(&s)
                && after.contains(&name_c.as_str()))
            .then(|| {
                let e = if s == name_a { b } else { a };
                (key.clone(), port_of(s), e)
            })
        })
        .collect();
    let mut out = LeaverRelayOutcome {
        keys: chosen.len(),
        e_held_after_the_drain: 0,
        e_kept: 0,
        s_kept: 0,
    };

    // E2 dies; the survivors' passes promote C and open their windows.
    ne.abort();
    run_until_members(dport, 3).await;
    run_for(Duration::from_secs(3)).await;
    // C leaves just after A's and B's heartbeats: its drain hands the keys
    // to their entrants and it tells discovery within the next step, and
    // the expiry below lands before either survivor's next heartbeat can
    // bring it the roster without C — S's window still names C, and C is
    // inside its forwarding grace. (A survivor that had adopted that
    // roster would mirror the expiry to E itself, through the window of
    // its own pass for the leave, and the relay would not be exercised.)
    while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 1000 {
        run_for(Duration::from_millis(250)).await;
    }
    nc.leave.notify_one();
    let mut waited = Duration::ZERO;
    loop {
        let mut held = 0;
        for (key, _, e) in &chosen {
            if client.holds(*e, key).await {
                held += 1;
            }
        }
        out.e_held_after_the_drain = held;
        if held == chosen.len() || waited >= Duration::from_secs(2) {
            break;
        }
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
    assert!(
        waited < Duration::from_secs(2),
        "the drain did not reach E before the survivors' next heartbeat"
    );
    // A client that still routes by the ring with E2 expires the keys on S;
    // S's window carries the expiry to C.
    for (key, s, _) in &chosen {
        assert_eq!(client.touch(*s, key, Some(0)).await, "S", "{key}");
    }
    run_until_gone(&nc, "C").await;
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(10)).await;
    for (key, s, e) in &chosen {
        if client.holds(*e, key).await {
            out.e_kept += 1;
        }
        if client.holds(*s, key).await {
            out.s_kept += 1;
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_expiry_relayed_to_a_leaving_node_goes_on_to_its_entrant() {
    let _spin = spin();
    let out = scenario_975_leaver_relay().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.e_held_after_the_drain, out.keys,
        "nothing to check, the drain did not reach E: {out:?}"
    );
    assert_eq!(out.s_kept, 0, "the expiry did not take on S: {out:?}");
    assert_eq!(
        out.e_kept, 0,
        "the entrant kept keys the leaver was told had expired: {out:?}"
    );
}

/// A, B, C with every key on both of its owners, settled past the
/// bootstrap joins' forwarding windows. Returns the ports, the names A, B,
/// C registered under, and the node handles (C's included, for the
/// scenarios that kill it).
struct Trio {
    dport: u16,
    disc: JoinHandle<()>,
    a: u16,
    b: u16,
    names: [String; 3],
    nodes: [Node; 3],
    client: Client,
}

async fn trio(dp: &mut Port, pa: &mut Port, pb: &mut Port, pc: &mut Port, keys: &[String]) -> Trio {
    trio_with(dp, None, pa, pb, pc, keys).await.0
}

/// `trio`, with a standby discovery replica on `standby` when given (its
/// handle returned alongside): every node lists the primary first, then it.
async fn trio_with(
    dp: &mut Port,
    standby: Option<&mut Port>,
    pa: &mut Port,
    pb: &mut Port,
    pc: &mut Port,
    keys: &[String],
) -> (Trio, Option<JoinHandle<()>>) {
    trio_with_liveness(dp, standby, Duration::from_secs(15), pa, pb, pc, keys).await
}

/// `trio_with`, the primary discovery evicting a node after `liveness`
/// of silence (its startup grace stays 15 s).
async fn trio_with_liveness(
    dp: &mut Port,
    standby: Option<&mut Port>,
    liveness: Duration,
    pa: &mut Port,
    pb: &mut Port,
    pc: &mut Port,
    keys: &[String],
) -> (Trio, Option<JoinHandle<()>>) {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let disc = start_discovery_with(
        dp,
        liveness,
        Duration::from_secs(15),
        discovery::Observer::default(),
    );
    let mut discovery_ports = vec![dport];
    let standby = standby.map(|port| {
        discovery_ports.push(port.number);
        start_discovery(port, Duration::from_secs(15))
    });
    settle().await;
    let mut client = Client::new();
    let na = start_node_with(pa, &discovery_ports, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node_with(pb, &discovery_ports, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node_with(pc, &discovery_ports, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let names = [
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    ];
    let ring3 = HashRing::new(names.to_vec());
    for key in keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = [a, b, c][names.iter().position(|n| n == owner).unwrap()];
            assert_eq!(client.set(port, key, "v1").await, "S", "{key} on {owner}");
        }
    }
    run_for(Duration::from_secs(70)).await;
    (
        Trio {
            dport,
            disc,
            a,
            b,
            names,
            nodes: [na, nb, nc],
            client,
        },
        standby,
    )
}

/// What one run of the #977 scenario saw.
#[derive(Debug)]
struct RelayOutcome {
    /// Keys A and C owned, that D takes from B once C is gone: A keeps
    /// them, B gets a copy from A's pass while handing off to D and
    /// relays it to D.
    keys: usize,
    /// Keys D holds once promoted, after the client expired them on A and
    /// A forwarded the expiry to D: B's relay, released afterwards,
    /// brought them back.
    d_revived: usize,
    a_kept: usize,
}

/// #977: a copy a re-replication pass delivered to a node whose handoff to
/// the joiner was in flight is relayed to the joiner from that node's
/// forward queue, as it arrived; a client's expiry forwarded to the joiner
/// meanwhile is stored there as an entry that has just expired, and the
/// relay, landing after it, counts the key as absent and revives it.
///
/// C dies while A's pass to B (promoted by the eviction) is held; D joins
/// and B's transfer to D is held, so the pass copy lands on B with its
/// handoff in flight; B's forward queue is held, so the relay waits;
/// the client expires the keys on A alone, and A forwards the expiry to
/// D; then B's relay is let through.
async fn scenario_977() -> RelayOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let keys: Vec<String> = (0..300).map(|i| format!("y{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b: _,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let [name_a, name_b, name_c] = names;
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);

    // C dies. A's pass promotes B for the keys A and C owned, but is held
    // before its first send.
    na.gates.pass.hold();
    nc.abort();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(6)).await;

    // D joins; B's transfer to D is held, so B's handoff stays in flight.
    nb.gates.transfer.hold();
    nb.gates.forward.hold();
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_for(Duration::from_secs(2)).await;
    let roster = roster(dport).await;
    assert_eq!(
        roster.len(),
        2,
        "D is not promoted while B's transfer is held: {roster:?}"
    );
    let name_d = {
        // Not in the roster yet: registered under the name it was started
        // with, which discovery reports once promoted; compute the ring
        // from the name it will have.
        "node-d".to_string()
    };
    let ring_abd = HashRing::new(vec![name_a.clone(), name_b.clone(), name_d.clone()]);
    let chosen: Vec<String> = keys
        .iter()
        .filter(|key| {
            let k = Key::unnamespaced(Bytes::from((*key).clone()));
            let before = ring3.owners(&k, 2);
            let after = ring_abd.owners(&k, 2);
            before.contains(&name_a.as_str())
                && before.contains(&name_c.as_str())
                && after.contains(&name_a.as_str())
                && after.contains(&name_d.as_str())
        })
        .cloned()
        .collect();
    let mut out = RelayOutcome {
        keys: chosen.len(),
        d_revived: 0,
        a_kept: 0,
    };

    // A's pass delivers the keys to B, which relays them to D — the relay
    // waits in B's held forward queue.
    na.gates.pass.release();
    run_for(Duration::from_secs(1)).await;
    // The client expires the keys on A alone; A forwards the expiry to D.
    for key in &chosen {
        assert_eq!(client.touch(a, key, Some(0)).await, "S", "{key}");
    }
    run_for(Duration::from_secs(1)).await;
    // B's relay lands on D after the expiry.
    nb.gates.forward.release();
    run_for(Duration::from_secs(1)).await;
    nb.gates.transfer.release();
    run_until_members(dport, 3).await;
    run_for(Duration::from_secs(10)).await;
    let d = pd.number;
    for key in &chosen {
        if client.holds(d, key).await {
            out.d_revived += 1;
        }
        if client.holds(a, key).await {
            out.a_kept += 1;
        }
    }
    disc.abort();
    for node in [na, nb, nd] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_relayed_copy_landing_after_a_forwarded_expiry_does_not_revive_the_key_on_the_joiner() {
    let _spin = spin();
    let out = scenario_977().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.a_kept, 0, "the expiry did not take on A: {out:?}");
    assert_eq!(
        out.d_revived, 0,
        "the relay revived keys the client had expired on the joiner: {out:?}"
    );
}

/// What one run of the #975 (first mechanism) scenario saw.
#[derive(Debug)]
struct LateCopyOutcome {
    /// Keys A and C owned, that D takes from B once C is gone.
    keys: usize,
    /// Of those, the keys whose pass copy reached B after B took its
    /// handoff snapshot: B held none of them before the pass was released
    /// and held them before its handoff finished. Zero means the scenario
    /// did not reach the state it is about.
    late_copies: usize,
    /// Keys B serves once D is gone and B owns them again: the pass copy
    /// that landed on B after its handoff snapshot was never marked, so
    /// it outlived the join, and the client's expiry on the owners never
    /// reached B.
    b_revived: usize,
    a_kept: usize,
}

/// #975, first mechanism: a re-replication copy that lands on a node after
/// its own join handoff took its snapshot — for a key the joiner owns and
/// this node does not — was stored without the dead-copy mark, so the
/// sweep never removed it, no write reached it, and it came back when the
/// node owned the key again.
async fn scenario_975_late_copy() -> LateCopyOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let keys: Vec<String> = (0..300).map(|i| format!("p{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let [name_a, name_b, name_c] = names;
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);

    na.gates.pass.hold();
    nc.abort();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(6)).await;
    nb.gates.transfer.hold();
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_for(Duration::from_secs(2)).await;
    assert_eq!(
        roster(dport).await.len(),
        2,
        "D is not promoted while B's transfer is held"
    );
    let ring_abd = HashRing::new(vec![name_a.clone(), name_b.clone(), "node-d".to_string()]);
    let chosen: Vec<String> = keys
        .iter()
        .filter(|key| {
            let k = Key::unnamespaced(Bytes::from((*key).clone()));
            let before = ring3.owners(&k, 2);
            let after = ring_abd.owners(&k, 2);
            before.contains(&name_a.as_str())
                && before.contains(&name_c.as_str())
                && after.contains(&name_a.as_str())
                && !after.contains(&name_b.as_str())
        })
        .cloned()
        .collect();
    let mut out = LateCopyOutcome {
        keys: chosen.len(),
        late_copies: 0,
        b_revived: 0,
        a_kept: 0,
    };
    // B owns none of these yet.
    let mut held_before = 0;
    for key in &chosen {
        if client.holds(b, key).await {
            held_before += 1;
        }
    }
    assert_eq!(held_before, 0, "B held keys before the pass: {out:?}");
    // The pass copies land on B after its snapshot, while its handoff is
    // in flight.
    na.gates.pass.release();
    run_for(Duration::from_secs(1)).await;
    for key in &chosen {
        if client.holds(b, key).await {
            out.late_copies += 1;
        }
    }
    nb.gates.transfer.release();
    run_until_members(dport, 3).await;
    // Past the join's confirmation on B and the sweep that follows it.
    run_for(Duration::from_secs(12)).await;
    let d = pd.number;
    // Both owners, as a replicating client does: the second leg may find
    // the key gone already, the first owner having forwarded the expiry
    // to the joiner ahead of it.
    for key in &chosen {
        for port in [a, d] {
            let reply = client.touch(port, key, Some(0)).await;
            assert!(reply == "S" || reply == "N", "{key} on {port}: {reply}");
        }
    }
    run_for(Duration::from_secs(1)).await;
    // D dies: B owns the keys again. A has nothing to re-replicate.
    nd.abort();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(10)).await;
    for key in &chosen {
        if client.holds(b, key).await {
            out.b_revived += 1;
        }
        if client.holds(a, key).await {
            out.a_kept += 1;
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_pass_copy_landing_after_the_handoff_snapshot_is_marked_like_the_keys_the_handoff_sent() {
    let _spin = spin();
    let out = scenario_975_late_copy().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert!(
        out.late_copies > 0,
        "nothing to check, no pass copy reached B after its snapshot: {out:?}"
    );
    assert_eq!(out.a_kept, 0, "the expiry did not take on A: {out:?}");
    assert_eq!(
        out.b_revived, 0,
        "B kept a copy of keys the join took from it and the client expired: {out:?}"
    );
}

/// What one run of the #975 (second mechanism) scenario saw.
#[derive(Debug)]
struct FlipPassOutcome {
    /// Keys A and B owned that D takes from B.
    keys: usize,
    /// Keys D holds after the client expired them on its owners (A and D):
    /// B's join-flip pass, released afterwards, sent D the dead copy B's
    /// handoff had marked.
    d_revived: usize,
    a_kept: usize,
}

/// #975, second mechanism: the re-replication pass a node runs when a join
/// flips its ring — a join whose `M` reached it before its heartbeat had
/// brought it the eviction the join follows, so the flip absorbs the
/// eviction and the pass re-replicates for it — sent the joiner the dead
/// copies its handoff had just marked, put-if-absent; one landing after
/// the client had expired the key on the joiner brought it back.
///
/// C dies; D registers the moment discovery has evicted C, just after A's
/// and B's heartbeats, so their `M` arrives while they still believe in C;
/// B's pass is held until the client has expired the keys on A and D.
async fn scenario_975_flip_pass() -> FlipPassOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let keys: Vec<String> = (0..300).map(|i| format!("f{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b: _,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let [name_a, name_b, name_c] = names;
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let ring_abd = HashRing::new(vec![name_a.clone(), name_b.clone(), "node-d".to_string()]);
    let chosen: Vec<String> = keys
        .iter()
        .filter(|key| {
            let k = Key::unnamespaced(Bytes::from((*key).clone()));
            let before = ring3.owners(&k, 2);
            let after = ring_abd.owners(&k, 2);
            before.contains(&name_a.as_str())
                && before.contains(&name_b.as_str())
                && after.contains(&name_a.as_str())
                && after.contains(&"node-d")
        })
        .cloned()
        .collect();
    let mut out = FlipPassOutcome {
        keys: chosen.len(),
        d_revived: 0,
        a_kept: 0,
    };

    // A's and B's heartbeats share a phase of the 5 s interval (A started
    // at `trio`'s first node, B a whole number of intervals later). C is
    // killed just after one, so discovery evicts it — 15 s of liveness
    // plus its sweep — early in an interval, and D, started the moment
    // the eviction shows, has its `M` on A and B before their next
    // heartbeat brings them the roster without C.
    nb.gates.pass.hold();
    let heartbeat_phase = na.started;
    while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 500 {
        run_for(Duration::from_millis(250)).await;
    }
    nc.abort();
    run_until_members(dport, 2).await;
    let since_heartbeat = (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000;
    assert!(
        since_heartbeat < 3000,
        "the eviction showed {since_heartbeat} ms after a heartbeat, too close to the next"
    );
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_until_members(dport, 3).await;
    let d = pd.number;
    // Before B's slot is confirmed (its next heartbeat): the client expires
    // the keys on their owners, then B's pass is let go. Both owners, as a
    // replicating client does: the second leg may find the key gone
    // already, the first owner having forwarded the expiry to the joiner
    // ahead of it.
    for key in &chosen {
        for port in [a, d] {
            let reply = client.touch(port, key, Some(0)).await;
            assert!(reply == "S" || reply == "N", "{key} on {port}: {reply}");
        }
    }
    nb.gates.pass.release();
    run_for(Duration::from_secs(11)).await;
    for key in &chosen {
        if client.holds(d, key).await {
            out.d_revived += 1;
        }
        if client.holds(a, key).await {
            out.a_kept += 1;
        }
    }
    disc.abort();
    for node in [na, nb, nd] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_join_flip_pass_does_not_send_the_joiner_the_dead_copies_its_handoff_marked() {
    let _spin = spin();
    let out = scenario_975_flip_pass().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.a_kept, 0, "the expiry did not take on A: {out:?}");
    assert_eq!(
        out.d_revived, 0,
        "the join-flip pass revived keys the client had expired on the joiner: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_right_after_a_join_does_not_revive_the_keys_the_join_took_and_the_client_removed()
{
    let _spin = spin();
    let out = scenario_970().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.x_held_before_the_join, out.keys,
        "nothing to check, X did not hold the keys: {out:?}"
    );
    assert_eq!(
        out.d_kept, 0,
        "the joiner kept keys the client removed: {out:?}"
    );
    assert_eq!(
        out.x_revived, 0,
        "the leave revived dead copies of keys the client removed: {out:?}"
    );
}

/// What one run of the tombstone-outliving-its-copy scenario saw.
#[derive(Debug)]
struct TombstoneOutcome {
    /// Keys A and C owned, that D takes from B once C is gone.
    keys: usize,
    b_held_after_the_recreation: usize,
    /// Keys B does not hold once D is gone and A's re-replication pass has
    /// offered it the fresh copy back.
    b_missing: usize,
    a_missing: usize,
}

/// A key deleted and created again within the tombstone's two minutes lost
/// a copy when its owner was displaced and then came back: the delete A's
/// window relayed to B left a tombstone there; the new value, which the
/// window relayed too and B stored as a handoff write, was under it; a
/// join displaced B and the sweep removed its dead copy, but not the
/// tombstone; the joiner's eviction made B an owner again, and A's
/// put-if-absent re-replication was refused by that tombstone, which
/// records a delete older than the copy being refused.
///
/// A, B and C hold keys; C is evicted, A's pass promotes B and opens A's
/// window toward it; inside the window the client deletes the keys on A
/// and creates them again; D joins and takes them from B; once the sweep
/// has removed B's dead copies, D dies, inside the tombstone's two
/// minutes, and B owns the keys again.
async fn scenario_tombstone_swept() -> TombstoneOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c, d) = (dp.number, pa.number, pb.number, pc.number, pd.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let (name_a, name_b, name_c) = (
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    );
    let port_of = |name: &str| -> u16 {
        [(&name_a, a), (&name_b, b), (&name_c, c)]
            .into_iter()
            .find(|(n, _)| n.as_str() == name)
            .map(|(_, port)| port)
            .unwrap()
    };
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let keys: Vec<String> = (0..300).map(|i| format!("z{i}")).collect();
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            assert_eq!(
                client.set(port_of(owner), key, "v1").await,
                "S",
                "{key} on {owner}"
            );
        }
    }
    run_for(Duration::from_secs(70)).await;

    // C dies; A's pass promotes B for the keys A and C owned and opens A's
    // window toward B for 60 s.
    nc.abort();
    run_until_members(dport, 2).await;
    let chosen: Vec<String> = keys
        .iter()
        .filter(|key| {
            let owners = ring3.owners(&Key::unnamespaced(Bytes::from((*key).clone())), 2);
            owners.contains(&name_a.as_str()) && owners.contains(&name_c.as_str())
        })
        .cloned()
        .collect();
    let mut waited = Duration::ZERO;
    loop {
        let mut held = 0;
        for key in &chosen {
            if client.holds(b, key).await {
                held += 1;
            }
        }
        if held == chosen.len() || waited >= Duration::from_secs(15) {
            assert_eq!(held, chosen.len(), "B was not promoted for the keys");
            break;
        }
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }

    // Inside the window: delete on A, which relays the delete to B (a
    // tombstone there), then create the keys again.
    for key in &chosen {
        let reply = client.delete(a, key).await;
        assert!(reply == "D" || reply == "N", "{key}: {reply}");
    }
    run_for(Duration::from_secs(2)).await;
    for key in &chosen {
        assert_eq!(client.set(a, key, "v2").await, "S", "{key}");
    }
    run_for(Duration::from_secs(1)).await;
    let mut b_held = 0;
    for key in &chosen {
        if client.holds(b, key).await {
            b_held += 1;
        }
    }

    // D joins and takes the keys from B while A stays; the sweep after the
    // join's confirmation removes B's dead copies. D then dies and B owns
    // the keys again.
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_until_members(dport, 3).await;
    let name_d = name_at(&roster(dport).await, d);
    let ring_abd = HashRing::new(vec![name_a.clone(), name_b.clone(), name_d.clone()]);
    let chosen: Vec<String> = chosen
        .into_iter()
        .filter(|key| {
            let owners = ring_abd.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            owners.contains(&name_a.as_str()) && owners.contains(&name_d.as_str())
        })
        .collect();
    run_for(Duration::from_secs(20)).await;
    nd.abort();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(30)).await;
    let mut out = TombstoneOutcome {
        keys: chosen.len(),
        b_held_after_the_recreation: b_held,
        b_missing: 0,
        a_missing: 0,
    };
    for key in &chosen {
        if !client.holds(b, key).await {
            out.b_missing += 1;
        }
        if !client.holds(a, key).await {
            out.a_missing += 1;
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_delete_tombstone_does_not_outlive_the_dead_copy_that_a_later_write_put_under_it() {
    let _spin = spin();
    let out = scenario_tombstone_swept().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert!(
        out.b_held_after_the_recreation > 0,
        "nothing to check, the window did not carry the new value to B: {out:?}"
    );
    assert_eq!(out.a_missing, 0, "A lost keys it owned throughout: {out:?}");
    assert_eq!(
        out.b_missing, 0,
        "B refused its owner's copy of a key created again after the delete: {out:?}"
    );
}

/// What one run of the #1276 scenario saw.
#[derive(Debug)]
struct EvictedReturnOutcome {
    /// Keys the client rewrote on the survivors while A was out, that A
    /// owns once it is back.
    rewritten: usize,
    /// Keys the client deleted on the survivors meanwhile, that A owns.
    deleted: usize,
    /// Of `rewritten`, those A answers with the value it held before the
    /// eviction, once the cluster is whole again.
    a_stale: usize,
    /// Of `deleted`, those A answers with a value.
    a_resurrected: usize,
    /// Of `rewritten`, those an owner no longer answers with the new value
    /// after the reclaim pass has run on every node.
    lost_after_reclaim: usize,
    /// Of `deleted`, those any owner answers with a value at the end.
    resurrected_after_reclaim: usize,
}

/// #1276: a node that stops heartbeating for longer than the liveness
/// window is evicted; the survivors re-replicate its keys and the client
/// writes to them. When the node comes back it announced itself with a
/// plain `P` and went straight back into the ring with the cache it held:
/// it served the old values, and the reclaim pass on the survivors, which
/// no longer own those keys, deleted the new ones.
///
/// A, B and C hold `v1` for every key on both owners (R=2). A's heartbeat
/// is held for 40 s, past the 15 s window, and it is evicted. On B and C
/// (the whole ring now) the client rewrites half of the keys as `v2` and
/// deletes the other half. A's heartbeat is let go.
async fn scenario_1276() -> EvictedReturnOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let c = pc.number;
    let keys: Vec<String> = (0..40).map(|i| format!("e{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());
    let owners_of = |key: &str| -> Vec<u16> {
        ring3
            .owners(&Key::unnamespaced(Bytes::from(key.to_string())), 2)
            .iter()
            .map(|owner| ports[names.iter().position(|n| n == *owner).unwrap()])
            .collect()
    };

    // A goes silent. Past the liveness window discovery evicts it, and B
    // and C adopt the two-node ring and re-replicate.
    na.gates.heartbeat.hold();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(20)).await;

    // The client works against what is left: even keys are rewritten,
    // odd keys are deleted, on both survivors.
    let mut rewritten = Vec::new();
    let mut deleted = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        for port in [b, c] {
            if index % 2 == 0 {
                assert_eq!(client.set(port, key, "v2").await, "S", "{key} on {port}");
            } else {
                let reply = client.delete(port, key).await;
                assert_ne!(reply, "W", "{key} on {port}");
            }
        }
        if owners_of(key).contains(&a) {
            if index % 2 == 0 {
                rewritten.push(key.clone());
            } else {
                deleted.push(key.clone());
            }
        }
    }

    // A comes back.
    na.gates.heartbeat.release();
    run_until_members(dport, 3).await;
    run_for(Duration::from_secs(60)).await;

    let mut out = EvictedReturnOutcome {
        rewritten: rewritten.len(),
        deleted: deleted.len(),
        a_stale: 0,
        a_resurrected: 0,
        lost_after_reclaim: 0,
        resurrected_after_reclaim: 0,
    };
    for key in &rewritten {
        if client.value(a, key).await.as_deref() == Some("v1") {
            out.a_stale += 1;
        }
    }
    for key in &deleted {
        if client.holds(a, key).await {
            out.a_resurrected += 1;
        }
    }

    // Past the reclaim grace and two passes: what the survivors no longer
    // own is removed.
    run_for(Duration::from_secs(120 + 2 * 30 + 30)).await;
    for key in keys.iter().step_by(2) {
        for port in owners_of(key) {
            if client.value(port, key).await.as_deref() != Some("v2") {
                out.lost_after_reclaim += 1;
            }
        }
    }
    for key in keys.iter().skip(1).step_by(2) {
        for port in owners_of(key) {
            if client.holds(port, key).await {
                out.resurrected_after_reclaim += 1;
            }
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    nc.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_that_comes_back_after_its_eviction_does_not_serve_what_it_held_before() {
    let _spin = spin();
    let out = scenario_1276().await;
    eprintln!("{out:?}");
    assert!(
        out.rewritten > 0 && out.deleted > 0,
        "nothing to check: {out:?}"
    );
    assert_eq!(
        out.a_stale, 0,
        "A served values from before its eviction: {out:?}"
    );
    assert_eq!(out.a_resurrected, 0, "A served deleted keys: {out:?}");
    assert_eq!(
        out.lost_after_reclaim, 0,
        "an owner lacks the value written while A was out once the reclaim pass has run: {out:?}"
    );
    assert_eq!(
        out.resurrected_after_reclaim, 0,
        "deleted keys are back on an owner: {out:?}"
    );
}

#[derive(Debug)]
struct WitnessesGoneOutcome {
    deleted: usize,
    a_stale: usize,
    a_resurrected: usize,
    d_wrong: usize,
}

async fn scenario_every_witness_of_an_eviction_gone(killed: bool) -> WitnessesGoneOutcome {
    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (c, d) = (pc.number, pd.number);
    let keys: Vec<String> = (0..40).map(|i| format!("w{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        nodes: [na, nb, nc],
        mut client,
        ..
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;

    na.gates.heartbeat.hold();
    run_until_members_below(dport, 3).await;
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_until_members(dport, 3).await;
    run_for(Duration::from_secs(25)).await;

    for (index, key) in keys.iter().enumerate() {
        for port in [b, c, d] {
            if index % 2 == 0 {
                client.set(port, key, "v2").await;
            } else {
                client.delete(port, key).await;
            }
        }
    }

    for (left, witness) in [&nb, &nc].into_iter().enumerate() {
        if killed {
            witness.abort();
        } else {
            witness.leave.notify_one();
        }
        run_until_members_below(dport, 3 - left).await;
        run_for(Duration::from_secs(10)).await;
    }
    for key in keys.iter().step_by(2) {
        assert_eq!(client.set(d, key, "v2").await, "S", "{key} on D");
    }

    na.gates.heartbeat.release();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(60)).await;

    let mut out = WitnessesGoneOutcome {
        deleted: 0,
        a_stale: 0,
        a_resurrected: 0,
        d_wrong: 0,
    };
    for (index, key) in keys.iter().enumerate() {
        let on_a = client.value(a, key).await;
        let on_d = client.value(d, key).await;
        if index % 2 == 0 {
            out.a_stale += usize::from(on_a.as_deref() == Some("v1"));
            out.d_wrong += usize::from(on_d.as_deref() != Some("v2"));
        } else {
            out.deleted += 1;
            out.a_resurrected += usize::from(on_a.is_some());
            out.d_wrong += usize::from(on_d.is_some());
        }
    }
    disc.abort();
    for node in [na, nb, nc, nd] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_does_not_serve_its_old_cache_once_every_witness_has_left() {
    let _spin = spin();
    let out = scenario_every_witness_of_an_eviction_gone(false).await;
    assert!(out.deleted > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.a_stale, out.a_resurrected, out.d_wrong),
        (0, 0, 0),
        "{out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_does_not_serve_its_old_cache_once_every_witness_was_evicted_too() {
    let _spin = spin();
    let out = scenario_every_witness_of_an_eviction_gone(true).await;
    assert!(out.deleted > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.a_stale, out.a_resurrected, out.d_wrong),
        (0, 0, 0),
        "{out:?}"
    );
}

/// What one run of the discovery-stall scenario saw.
#[derive(Debug)]
struct StallOutcome {
    /// Copies (key, owner) the client wrote before the stall.
    copies: usize,
    /// Of those, the ones an owner no longer answers with the value after
    /// the stall and the minute that follows.
    lost: usize,
}

/// Discovery itself stops for longer than the liveness window (a stopped
/// process, a paused VM) and, on resuming, sweeps before it has read the
/// nodes' heartbeats: every node is evicted, though none of them was ever
/// silent. They announce themselves again at once. Nobody moved on without
/// them, so none may be sent back through a join (which would empty its
/// cache): every copy survives.
async fn scenario_discovery_stall() -> StallOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let c = pc.number;
    let keys: Vec<String> = (0..40).map(|i| format!("s{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());

    // The clock jumps 25 s in one step: the sweep, whose ticks are a second
    // apart, finds every heartbeat 25 s old; the nodes' own timers fire in
    // the same step, but their heartbeats are read after the sweep.
    tokio::time::advance(Duration::from_secs(25)).await;
    settle().await;
    run_for(Duration::from_secs(60)).await;
    run_until_members(dport, 3).await;

    let mut out = StallOutcome { copies: 0, lost: 0 };
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            out.copies += 1;
            if client.value(port, key).await.as_deref() != Some("v1") {
                out.lost += 1;
            }
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    nc.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn nodes_evicted_while_discovery_itself_was_stalled_keep_their_caches() {
    let _spin = spin();
    let out = scenario_discovery_stall().await;
    eprintln!("{out:?}");
    assert!(out.copies > 0, "nothing to check: {out:?}");
    assert_eq!(out.lost, 0, "a stall of discovery emptied caches: {out:?}");
}

/// #1312: the first sweep after discovery was stopped for several liveness
/// windows must not evict the nodes whose heartbeats it has not yet read.
/// Before the fix it evicted all three (and `L` answered an empty roster
/// until they announced themselves again, several seconds later); the clock
/// is not moved after the jump, so this reads the roster the first sweep
/// leaves.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn the_first_sweep_after_discovery_was_stopped_leaves_the_roster_as_it_was() {
    let _spin = spin();
    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let keys: Vec<String> = (0..4).map(|i| format!("t{i}")).collect();
    let Trio {
        dport,
        disc,
        names,
        nodes: [na, nb, nc],
        ..
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let before = roster(dport).await;
    assert_eq!(before.len(), 3, "{before:?}");

    // The clock jumps 50 s, over three liveness windows, in one step.
    tokio::time::advance(Duration::from_secs(50)).await;
    settle().await;
    let after = roster(dport).await;
    let mut listed: Vec<String> = after.iter().map(|(name, _)| name.clone()).collect();
    listed.sort();
    let mut expected = names.to_vec();
    expected.sort();
    assert_eq!(
        listed, expected,
        "the first sweep after a stall evicted nodes"
    );
    disc.abort();
    na.abort();
    nb.abort();
    nc.abort();
}

/// #1311: the path between every node and discovery is cut for longer than
/// the liveness window while discovery itself keeps sweeping, so each node
/// is evicted on its own tick. Nobody was left to move on without them: the
/// nodes stayed reachable from clients and from each other, no roster change
/// reached anyone, and nothing was rewritten elsewhere. When the path heals
/// each node announces itself again, and none may be sent back through a
/// join (which empties its cache): every copy survives.
///
/// `cut_gap` is the delay between one node's heartbeat being held and the
/// next one's, so the nodes cross the liveness window on different ticks;
/// `release_gap` the same for letting them through again.
async fn scenario_all_silent(cut_gap: Duration, release_gap: Duration) -> StallOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let c = pc.number;
    let keys: Vec<String> = (0..40).map(|i| format!("z{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());

    na.gates.heartbeat.hold();
    run_for(cut_gap).await;
    nb.gates.heartbeat.hold();
    run_for(cut_gap).await;
    nc.gates.heartbeat.hold();
    // Long enough for the last of them to be evicted too.
    run_for(Duration::from_secs(40)).await;
    na.gates.heartbeat.release();
    run_for(release_gap).await;
    nb.gates.heartbeat.release();
    run_for(release_gap).await;
    nc.gates.heartbeat.release();
    run_for(Duration::from_secs(120)).await;
    run_until_members(dport, 3).await;

    let mut out = StallOutcome { copies: 0, lost: 0 };
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            out.copies += 1;
            if client.value(port, key).await.as_deref() != Some("v1") {
                out.lost += 1;
            }
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    nc.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn nodes_all_silent_to_discovery_at_once_keep_their_caches() {
    let _spin = spin();
    let out = scenario_all_silent(Duration::ZERO, Duration::ZERO).await;
    eprintln!("{out:?}");
    assert!(out.copies > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.lost, 0,
        "a partition of every node from discovery emptied caches: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn nodes_silent_to_discovery_on_different_ticks_keep_their_caches() {
    let _spin = spin();
    let out = scenario_all_silent(Duration::from_secs(4), Duration::from_secs(7)).await;
    eprintln!("{out:?}");
    assert!(out.copies > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.lost, 0,
        "nodes evicted on different ticks and healed one by one emptied caches: {out:?}"
    );
}

/// What one run of the heal-between-evictions scenario saw.
#[derive(Debug)]
struct HealOutcome {
    /// Nodes discovery still listed when the path healed: the ones that
    /// were cut off just the same but had not crossed the liveness window
    /// yet. Zero means every node was evicted before the heal, which is the
    /// all-silent scenario above and not what this one checks.
    still_listed: usize,
    /// Members discovery listed when the survivor's path was let through,
    /// when that was after the evicted nodes' (zero otherwise): three means
    /// both registered again before the survivor's first heartbeat.
    members_at_survivor_release: usize,
    /// Copies (key, owner) the client wrote before the cut.
    copies: usize,
    /// Of those, the ones an owner no longer answers with the value after
    /// the heal and the two minutes that follow.
    lost: usize,
}

/// Runs until discovery lists fewer than `members` nodes.
async fn run_until_members_below(dport: u16, members: usize) {
    let mut waited = Duration::ZERO;
    while roster(dport).await.len() >= members {
        assert!(
            waited < Duration::from_secs(60),
            "discovery never listed fewer than {members} members"
        );
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
}

/// Issue #1479, the other shape of #1311: the path between every node and
/// discovery is cut at about the same time, so the nodes' last heartbeats
/// differ by at most a heartbeat interval (A's and B's just before the cut,
/// C's one interval later) and they cross the liveness window on
/// different sweep ticks. The path heals once two of the three are evicted,
/// while the last is still listed. That one was cut off just the same — it
/// saw no roster without the evicted nodes and took nothing over — so the
/// evicted nodes must not be sent back through a join either: every copy
/// survives. Two evicted, not one, because with R=2 a single evicted node
/// is refilled from the other owner when it rejoins and nothing is lost;
/// the keys both evicted nodes own have no other copy.
///
/// `survivor_held_after` is how long after A's and B's paths C's is cut: one
/// heartbeat interval is the scenario above, two leave C silent for 5 to 9 s
/// when A and B are evicted. `survivor_released_after_announce` (issue
/// #1532) lets A and B through and C's path only once both have announced
/// themselves again: with it false all three are released together and C's
/// open connection delivers its heartbeat before A's and B's announces
/// (which wait out a heartbeat interval) reach discovery; with it true
/// the evicted nodes announce first, while C, silent since before their
/// eviction, is still listed.
async fn scenario_heal_between_evictions(
    survivor_held_after: Duration,
    survivor_released_after_announce: bool,
) -> HealOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let c = pc.number;
    let keys: Vec<String> = (0..40).map(|i| format!("z{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());

    // The three heartbeats share a phase of the 5 s interval (`trio` starts
    // the nodes whole intervals apart). A and B are held just after one
    // heartbeat, C after the next: its last heartbeat is one interval
    // younger, so with the sweep ticking every 3.75 s it is evicted a tick
    // or two after them.
    let heartbeat_phase = na.started;
    while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 500 {
        run_for(Duration::from_millis(250)).await;
    }
    na.gates.heartbeat.hold();
    nb.gates.heartbeat.hold();
    run_for(survivor_held_after).await;
    nc.gates.heartbeat.hold();
    // The first two evictions; the path heals at once, before C's.
    run_until_members_below(dport, 2).await;
    let still_listed = roster(dport).await.len();
    na.gates.heartbeat.release();
    nb.gates.heartbeat.release();
    let mut members_at_survivor_release = 0;
    if survivor_released_after_announce {
        // A and B retry their registration after one heartbeat interval
        // (5 s). C is let through only once both are registered again, or
        // when the wait runs out just before C itself would be evicted.
        for _ in 0..110 {
            run_for(Duration::from_millis(50)).await;
            if roster(dport).await.len() >= 3 {
                break;
            }
        }
        members_at_survivor_release = roster(dport).await.len();
    }
    nc.gates.heartbeat.release();
    run_for(Duration::from_secs(120)).await;
    run_until_members(dport, 3).await;

    let mut out = HealOutcome {
        still_listed,
        members_at_survivor_release,
        copies: 0,
        lost: 0,
    };
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            out.copies += 1;
            if client.value(port, key).await.as_deref() != Some("v1") {
                out.lost += 1;
            }
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    nc.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn nodes_evicted_before_the_rest_of_a_silent_fleet_keep_their_caches_when_the_path_heals_in_between()
 {
    let _spin = spin();
    let out = scenario_heal_between_evictions(Duration::from_secs(5), false).await;
    eprintln!("{out:?}");
    assert!(out.copies > 0, "nothing to check: {out:?}");
    assert!(
        out.still_listed > 0,
        "every node was evicted before the heal, so this is the all-silent case: {out:?}"
    );
    assert_eq!(
        out.lost, 0,
        "a node evicted while the rest of the silent fleet was still listed emptied its cache: {out:?}"
    );
}

/// Issue #1532, the other arrival order of the scenario above: the evicted
/// nodes' paths heal first and their announces reach discovery while the
/// survivor, silent since before their eviction, is still listed and has not
/// heartbeated yet. It was cut off just the same and must not make them
/// start over.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn nodes_evicted_before_a_silent_survivor_keep_their_caches_when_they_announce_first() {
    let _spin = spin();
    let out = scenario_heal_between_evictions(Duration::from_secs(10), true).await;
    eprintln!("{out:?}");
    assert!(out.copies > 0, "nothing to check: {out:?}");
    assert!(
        out.still_listed > 0,
        "every node was evicted before the heal, so this is the all-silent case: {out:?}"
    );
    assert_eq!(
        out.members_at_survivor_release, 3,
        "the evicted nodes were not registered again before the survivor's heartbeat: {out:?}"
    );
    assert_eq!(
        out.lost, 0,
        "a node announcing before the silent survivor's heartbeat emptied its cache: {out:?}"
    );
}

/// What one run of the #2441 scenario saw.
#[derive(Debug)]
struct LeaveBeforePromotionOutcome {
    /// Keys A and X owned in {A, B, C, X}, that F takes from X in
    /// {A, B, C, X, F}, and that X owns again in {B, C, X, F}.
    keys: usize,
    /// Members once F's join is promoted.
    members_after: usize,
    /// Of the keys, those X no longer holds once the join is confirmed and
    /// its sweep has run.
    x_missing: usize,
}

/// #2441: a join source marks the keys it gives up by the ring it computed
/// when the join began. A, B, C and X hold keys; F starts to join while X's
/// transfer is held; A leaves (or is killed and evicted) after its own
/// handoff and before F is promoted; then X's transfer goes on. F is promoted into {B, C, X, F}, where X owns again
/// some of the keys it marked. Once the join is confirmed and the sweep has
/// run, X must still hold them.
async fn scenario_leave_before_promotion(kill: bool) -> LeaveBeforePromotionOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut px, mut pf) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c, x, f) = (
        dp.number, pa.number, pb.number, pc.number, px.number, pf.number,
    );
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let nx = start_node(&mut px, dport, Some("node-x"));
    run_for(Duration::from_secs(25)).await;
    let roster4 = roster(dport).await;
    assert_eq!(roster4.len(), 4, "A, B, C and X are members: {roster4:?}");
    let names = [
        name_at(&roster4, a),
        name_at(&roster4, b),
        name_at(&roster4, c),
        name_at(&roster4, x),
    ];
    let ports = [a, b, c, x];
    let ring4 = HashRing::new(names.to_vec());
    let keys: Vec<String> = (0..400).map(|i| format!("p{i}")).collect();
    for key in &keys {
        for owner in ring4.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            assert_eq!(client.set(port, key, "v1").await, "S", "{key} on {owner}");
        }
    }
    run_for(Duration::from_secs(70)).await;

    nx.gates.transfer.hold();
    let nf = start_node(&mut pf, dport, Some("node-f"));
    run_for(Duration::from_secs(10)).await;
    assert_eq!(
        roster(dport).await.len(),
        4,
        "F is not promoted while X's transfer is held"
    );
    if kill {
        na.abort();
    } else {
        na.leave.notify_one();
        run_until_gone(&na, "A").await;
    }
    run_until_members(dport, 3).await;
    nx.gates.transfer.release();
    run_until_members(dport, 4).await;
    let roster_after = roster(dport).await;
    let name_f = name_at(&roster_after, f);
    let ring5 = HashRing::new(vec![
        names[0].clone(),
        names[1].clone(),
        names[2].clone(),
        names[3].clone(),
        name_f.clone(),
    ]);
    let ring_after = HashRing::new(roster_after.iter().map(|(n, _)| n.clone()).collect());
    let chosen: Vec<&String> = keys
        .iter()
        .filter(|key| {
            let k = Key::unnamespaced(Bytes::from((*key).clone()));
            let before = ring4.owners(&k, 2);
            let during = ring5.owners(&k, 2);
            before.contains(&names[0].as_str())
                && before.contains(&names[3].as_str())
                && !during.contains(&names[3].as_str())
                && ring_after.owners(&k, 2).contains(&names[3].as_str())
        })
        .collect();
    let mut out = LeaveBeforePromotionOutcome {
        keys: chosen.len(),
        members_after: roster_after.len(),
        x_missing: 0,
    };
    run_for(Duration::from_secs(130)).await;
    for key in &chosen {
        if !client.holds(x, key).await {
            out.x_missing += 1;
        }
    }
    disc.abort();
    for node in [nb, nc, nx, nf] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_before_a_join_is_promoted_does_not_sweep_the_keys_the_source_owns_again() {
    let _spin = spin();
    let out = scenario_leave_before_promotion(false).await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.members_after, 4, "{out:?}");
    assert_eq!(
        out.x_missing, 0,
        "a source swept keys it owns in the promoted ring: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_eviction_before_a_join_is_promoted_does_not_sweep_the_keys_the_source_owns_again() {
    let _spin = spin();
    let out = scenario_leave_before_promotion(true).await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.members_after, 4, "{out:?}");
    assert_eq!(
        out.x_missing, 0,
        "a source swept keys it owns in the promoted ring: {out:?}"
    );
}

/// What one run of the #2442 scenario saw.
#[derive(Debug)]
struct UnconfirmedJoinRefusalOutcome {
    /// Keys D takes from neither A nor anyone A stands in for: A owns them
    /// in neither {A, B, C} nor {A, B, C, D}, and D owns them in the latter.
    not_a_keys: usize,
    /// Of those, the deletes A answered other than `W`.
    not_a_accepted: usize,
    /// Keys D takes from A.
    a_keys: usize,
    /// Of those, the reads A answered other than with the value: A refused
    /// a key it is the listed owner for in D's place.
    a_refused: usize,
}

/// #2442: while A's handoff to D is complete but the join unconfirmed, A
/// serves the keys D took from it, since no client can route to D yet. It
/// must still refuse the keys it never owned: a client with an old list
/// that sends A a delete it does not own takes an `N` for an acknowledgement
/// and never retries on the real owner. C's transfer is held so the join
/// stays unconfirmed.
async fn scenario_unconfirmed_join_refusal() -> UnconfirmedJoinRefusalOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let names = [
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    ];
    let ring3 = HashRing::new(names.to_vec());
    let ports = [a, b, c];
    let keys: Vec<String> = (0..300).map(|i| format!("u{i}")).collect();
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            assert_eq!(client.set(port, key, "v1").await, "S", "{key} on {owner}");
        }
    }
    run_for(Duration::from_secs(70)).await;

    nc.gates.transfer.hold();
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_for(Duration::from_secs(10)).await;
    assert_eq!(
        roster(dport).await.len(),
        3,
        "D is not promoted while C's transfer is held"
    );
    let name_d = "node-d".to_string();
    let ring4 = HashRing::new(vec![
        names[0].clone(),
        names[1].clone(),
        names[2].clone(),
        name_d.clone(),
    ]);
    let mut out = UnconfirmedJoinRefusalOutcome {
        not_a_keys: 0,
        not_a_accepted: 0,
        a_keys: 0,
        a_refused: 0,
    };
    for key in &keys {
        let k = Key::unnamespaced(Bytes::from(key.clone()));
        let before = ring3.owners(&k, 2);
        let after = ring4.owners(&k, 2);
        if !after.contains(&name_d.as_str()) {
            continue;
        }
        if before.contains(&names[0].as_str()) && !after.contains(&names[0].as_str()) {
            out.a_keys += 1;
            if client.value(a, key).await.as_deref() != Some("v1") {
                out.a_refused += 1;
            }
        } else if !before.contains(&names[0].as_str()) && !after.contains(&names[0].as_str()) {
            out.not_a_keys += 1;
            if client.delete(a, key).await != "W" {
                out.not_a_accepted += 1;
            }
        }
    }
    nc.gates.transfer.release();
    disc.abort();
    for node in [na, nb, nc, nd] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_does_not_serve_keys_it_never_owned_while_a_join_is_unconfirmed() {
    let _spin = spin();
    let out = scenario_unconfirmed_join_refusal().await;
    eprintln!("{out:?}");
    assert!(
        out.not_a_keys > 0 && out.a_keys > 0,
        "nothing to check: {out:?}"
    );
    assert_eq!(
        out.not_a_accepted, 0,
        "a node answered a delete for a key it never owned: {out:?}"
    );
    assert_eq!(
        out.a_refused, 0,
        "a node refused a key the unconfirmed join took from it: {out:?}"
    );
}

// ---------------------------------------------------------------------
// A node asked to leave while another node's join is still pending.
// ---------------------------------------------------------------------

/// What one run of the leave-during-a-pending-join scenario saw.
#[derive(Debug)]
struct PendingJoinLeaveOutcome {
    /// Keys A owned in {A, B, C}.
    a_keys: usize,
    /// Of those, keys an owner in {B, C} (the published ring after A's
    /// leave) does not hold.
    missing_on_new_owner: usize,
    /// Of those, keys the joiner D, which was never promoted, holds.
    on_d: usize,
    /// Members discovery lists once A has left.
    members_after: usize,
}

/// A, B and C hold 300 keys. D starts to join while B's transfer is held, so
/// discovery keeps D `Joining` (unpublished) while A and C finish their
/// share. Then A is asked to leave. The ring clients route by after that is
/// {B, C}; every key A owned must be on its owner there, whichever of them
/// the drain picked for it. D is neither a member nor a place to put keys:
/// `T` lists it, `L` does not.
async fn scenario_leave_during_pending_join(replication: usize) -> PendingJoinLeaveOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b, c, d) = (dp.number, pa.number, pb.number, pc.number, pd.number);
    let keys: Vec<String> = (0..300).map(|i| format!("y{i}")).collect();
    let listener = dp.take_listener();
    let disc = tokio::spawn(async move {
        let r = discovery::run_on_listener(
            listener,
            Duration::from_secs(15),
            Duration::from_secs(15),
            replication,
            None,
            None,
            None,
            None,
            discovery::Observer::default(),
        )
        .await;
        eprintln!("discovery ended: {r:?}");
    });
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let names = [
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    ];
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), replication) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            assert_eq!(client.set(port, key, "v1").await, "S", "{key} on {owner}");
        }
    }
    run_for(Duration::from_secs(70)).await;

    nb.gates.transfer.hold();
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_for(Duration::from_secs(10)).await;
    let r = roster(dport).await;
    assert_eq!(
        r.len(),
        3,
        "D is not promoted while B's transfer is held: {r:?}"
    );

    na.leave.notify_one();
    run_until_gone(&na, "A").await;
    run_for(Duration::from_secs(2)).await;
    let r = roster(dport).await;
    assert_eq!(r.len(), 2, "A left, D is still not a member: {r:?}");
    let members_after = r.len();

    let ring_bc = HashRing::new(vec![names[1].clone(), names[2].clone()]);
    let mut out = PendingJoinLeaveOutcome {
        a_keys: 0,
        missing_on_new_owner: 0,
        on_d: 0,
        members_after,
    };
    for key in &keys {
        let key_bytes = Key::unnamespaced(Bytes::from(key.clone()));
        if !ring3
            .owners(&key_bytes, replication)
            .contains(&names[0].as_str())
        {
            continue;
        }
        out.a_keys += 1;
        let mut missing = false;
        for owner in ring_bc.owners(&key_bytes, replication) {
            let port = if owner == names[1] { b } else { c };
            if !client.holds(port, key).await {
                missing = true;
            }
        }
        if missing {
            out.missing_on_new_owner += 1;
        }
        if client.holds(d, key).await {
            out.on_d += 1;
        }
    }
    disc.abort();
    for n in [nb, nc, nd] {
        n.abort();
    }
    out
}

/// The drain's ring is the published one: a joiner discovery has not
/// promoted is not an owner in it, so it neither takes keys the leaver
/// would have sent to B or C nor makes the leaver skip keys it ranks above
/// the leaver for.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_asked_to_leave_hands_off_by_the_published_ring_while_a_join_is_pending() {
    let _spin = spin();
    let out = scenario_leave_during_pending_join(1).await;
    eprintln!("{out:?}");
    assert!(out.a_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.members_after, 2, "{out:?}");
    assert_eq!(
        out.missing_on_new_owner, 0,
        "the drain dropped or misdirected keys: {out:?}"
    );
    assert_eq!(
        out.on_d, 0,
        "the drain sent keys to an unpublished node: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_asked_to_leave_hands_off_by_the_published_ring_while_a_join_is_pending_at_r2() {
    let _spin = spin();
    let out = scenario_leave_during_pending_join(2).await;
    eprintln!("{out:?}");
    assert!(out.a_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.members_after, 2, "{out:?}");
    assert_eq!(
        out.missing_on_new_owner, 0,
        "the drain dropped or misdirected keys: {out:?}"
    );
    assert_eq!(
        out.on_d, 0,
        "the drain sent keys to an unpublished node: {out:?}"
    );
}

// ---------------------------------------------------------------------
// A node asked to leave right after discovery restarted.
// ---------------------------------------------------------------------

/// What one run of the restart-then-leave scenario saw.
#[derive(Debug)]
struct RestartLeaveOutcome {
    /// Keys A owned in {A, B, C} (R=1, so each lives only on its owner).
    a_keys: usize,
    /// Of those, keys an owner in {B, C} does not hold after A left.
    missing: usize,
    /// Members discovery lists once A has left.
    members_after: usize,
}

/// A, B and C hold 300 keys at R=1; discovery is replaced by a new process
/// (empty registry, 15 s startup grace); A is asked to leave `leave_after`
/// later. A's roster fetch then meets either a registry that does not list
/// it yet or discovery's `B` answer; the drain has 25 s to get through.
async fn scenario_restart_then_leave(leave_after: Duration) -> RestartLeaveOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let replication = 1;
    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let keys: Vec<String> = (0..300).map(|i| format!("y{i}")).collect();
    let listener = dp.take_listener();
    let disc = tokio::spawn(async move {
        let r = discovery::run_on_listener(
            listener,
            Duration::from_secs(15),
            Duration::from_secs(15),
            replication,
            None,
            None,
            None,
            None,
            discovery::Observer::default(),
        )
        .await;
        eprintln!("discovery ended: {r:?}");
    });
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let roster3 = roster(dport).await;
    assert_eq!(roster3.len(), 3, "A, B and C are members: {roster3:?}");
    let names = [
        name_at(&roster3, a),
        name_at(&roster3, b),
        name_at(&roster3, c),
    ];
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());
    for key in &keys {
        for owner in ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), replication) {
            let port = ports[names.iter().position(|n| n == owner).unwrap()];
            assert_eq!(client.set(port, key, "v1").await, "S", "{key} on {owner}");
        }
    }
    run_for(Duration::from_secs(70)).await;

    // Discovery restarts: a new process on the same port.
    disc.abort();
    run_for(Duration::from_secs(1)).await;
    let listener = TcpListener::bind(("127.0.0.1", dport)).await.unwrap();
    let disc2 = tokio::spawn(async move {
        let r = discovery::run_on_listener(
            listener,
            Duration::from_secs(15),
            Duration::from_secs(15),
            replication,
            None,
            None,
            None,
            None,
            discovery::Observer::default(),
        )
        .await;
        eprintln!("discovery (restarted) ended: {r:?}");
    });
    run_for(leave_after).await;

    na.leave.notify_one();
    run_until_gone(&na, "A").await;
    run_for(Duration::from_secs(40)).await;
    let members_after = roster(dport).await.len();

    let ring_bc = HashRing::new(vec![names[1].clone(), names[2].clone()]);
    let mut out = RestartLeaveOutcome {
        a_keys: 0,
        missing: 0,
        members_after,
    };
    for key in &keys {
        let key_bytes = Key::unnamespaced(Bytes::from(key.clone()));
        if !ring3
            .owners(&key_bytes, replication)
            .contains(&names[0].as_str())
        {
            continue;
        }
        out.a_keys += 1;
        for owner in ring_bc.owners(&key_bytes, replication) {
            let port = if owner == names[1] { b } else { c };
            if !client.holds(port, key).await {
                out.missing += 1;
            }
        }
    }
    disc2.abort();
    nb.abort();
    nc.abort();
    out
}

/// A SIGTERM 7 s after the restart lands while discovery still answers `B`
/// (its startup grace is 15 s): the drain must wait for the roster rather
/// than give up on its first fetch and leave with every key still on A.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_asked_to_leave_during_discovery_startup_grace_still_hands_off() {
    let _spin = spin();
    let out = scenario_restart_then_leave(Duration::from_secs(7)).await;
    eprintln!("{out:?}");
    assert!(out.a_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.members_after, 2, "A is gone from the roster: {out:?}");
    assert_eq!(
        out.missing, 0,
        "A left without handing its keys off: {out:?}"
    );
}

/// A SIGTERM 1 s after the restart: A has not registered with the new
/// discovery yet (its next heartbeat is up to 5 s away), which closes the
/// `T` connection instead of answering.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_asked_to_leave_before_it_re_registered_with_a_restarted_discovery_still_hands_off()
{
    let _spin = spin();
    let out = scenario_restart_then_leave(Duration::from_secs(1)).await;
    eprintln!("{out:?}");
    assert!(out.a_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.members_after, 2, "A is gone from the roster: {out:?}");
    assert_eq!(
        out.missing, 0,
        "A left without handing its keys off: {out:?}"
    );
}

/// B's first `C` for J's join fails (as a dial error to discovery would)
/// while A's lands. Returns how long J took to be listed, if it was within
/// `limit` of starting.
async fn scenario_failed_completion_report(limit: Duration) -> Option<Duration> {
    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pj) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b) = (dp.number, pa.number, pb.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    assert_eq!(roster(dport).await.len(), 2);
    for i in 0..50 {
        let key = format!("k{i}");
        for port in [a, b] {
            assert_eq!(client.set(port, &key, "v").await, "S");
        }
    }

    nb.gates
        .failed_reports
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    let nj = start_node(&mut pj, dport, Some("node-j"));
    let mut listed = None;
    while started.elapsed() < limit {
        if roster(dport).await.len() == 3 {
            listed = Some(started.elapsed());
            break;
        }
        run_for(Duration::from_millis(250)).await;
    }
    disc.abort();
    for n in [na, nb, nj] {
        n.abort();
    }
    listed
}

/// One failed `C` used to leave the join waiting out its 60 s migration
/// timeout, then abandoned; B now sends it again.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_join_goes_through_when_a_sources_first_completion_report_fails() {
    let _spin = spin();
    let listed = scenario_failed_completion_report(Duration::from_secs(40)).await;
    eprintln!("listed after {listed:?}");
    assert!(listed.is_some(), "J was not listed within 40 s of starting");
}

#[derive(Debug)]
struct AbandonedJoinerOutcome {
    /// Keys the joiner owns once promoted.
    j_keys: usize,
    /// Of those, rewritten in the gap but answered with the old value.
    j_stale_rewritten: usize,
    /// Of those, deleted in the gap but answered with the old value.
    j_resurrected_deleted: usize,
    /// Of those, answered with anything else that is wrong.
    j_wrong_other: usize,
    /// Wrong answers from the other two nodes, for the keys they own.
    owners_bad: usize,
    j_promoted: bool,
}

/// A and B at R=2 hold 200 keys at `v1`. J joins; with `abandon`, B's
/// transfer is held past the migration timeout, so the join is abandoned
/// after A has handed J its share. The client then rewrites the even keys
/// to `v2` and deletes the odd ones on their owners under `{A, B}`, and J's
/// next join is let through.
async fn scenario_abandoned_joiner(abandon: bool) -> AbandonedJoinerOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pj) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b, j) = (dp.number, pa.number, pb.number, pj.number);
    let keys: Vec<String> = (0..200).map(|i| format!("q{i}")).collect();
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let r = roster(dport).await;
    assert_eq!(r.len(), 2, "{r:?}");
    for key in &keys {
        for port in [a, b] {
            assert_eq!(client.set(port, key, "v1").await, "S", "{key} on {port}");
        }
    }
    run_for(Duration::from_secs(10)).await;

    if abandon {
        nb.gates.transfer.hold();
    }
    let nj = start_node(&mut pj, dport, Some("node-j"));
    // The migration timeout is 60 s plus 5 ms an entry; then a sweep tick.
    run_for(Duration::from_secs(62)).await;
    nb.gates.transfer.release();
    run_for(Duration::from_millis(1500)).await;

    // The client writes by the roster it gets now, to every owner.
    let r = roster(dport).await;
    let port_of = |name: &str| -> u16 {
        let addr = &r.iter().find(|(n, _)| n == name).unwrap().1;
        addr.rsplit(':').next().unwrap().parse().unwrap()
    };
    let ring_now = HashRing::new(r.iter().map(|(n, _)| n.clone()).collect());
    for (index, key) in keys.iter().enumerate() {
        let k = Key::unnamespaced(Bytes::from(key.clone()));
        for owner in ring_now.owners(&k, 2) {
            let port = port_of(owner);
            if index % 2 == 0 {
                assert_eq!(client.set(port, key, "v2").await, "S", "{key} on {port}");
            } else {
                let reply = client.delete(port, key).await;
                assert_ne!(reply, "W", "{key} on {port}");
            }
        }
    }
    let mut waited = Duration::ZERO;
    let mut promoted = false;
    while waited < Duration::from_secs(90) {
        if roster(dport).await.len() == 3 {
            promoted = true;
            break;
        }
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
    run_for(Duration::from_secs(2)).await;
    let r = roster(dport).await;
    let names: Vec<String> = r.iter().map(|(n, _)| n.clone()).collect();
    let ring = HashRing::new(names);
    let jname = name_at(&r, j);
    let aname = name_at(&r, a);
    let mut out = AbandonedJoinerOutcome {
        j_keys: 0,
        j_stale_rewritten: 0,
        j_resurrected_deleted: 0,
        j_wrong_other: 0,
        owners_bad: 0,
        j_promoted: promoted,
    };
    for (index, key) in keys.iter().enumerate() {
        let k = Key::unnamespaced(Bytes::from(key.clone()));
        let owners = ring.owners(&k, 2);
        for owner in &owners {
            if *owner == jname.as_str() {
                continue;
            }
            let port = if *owner == aname.as_str() { a } else { b };
            let v = client.value(port, key).await;
            let good = if index % 2 == 0 {
                v.as_deref() == Some("v2")
            } else {
                v.is_none()
            };
            if !good {
                out.owners_bad += 1;
            }
        }
        if !owners.contains(&jname.as_str()) {
            continue;
        }
        out.j_keys += 1;
        let v = client.value(j, key).await;
        match (index % 2 == 0, v.as_deref()) {
            (true, Some("v2")) | (false, None) => {}
            (true, Some("v1")) => out.j_stale_rewritten += 1,
            (false, Some("v1")) => out.j_resurrected_deleted += 1,
            _ => out.j_wrong_other += 1,
        }
    }
    disc.abort();
    for n in [na, nb, nj] {
        n.abort();
    }
    out
}

/// The joiner of an abandoned join held the copies A had handed it, and
/// the next join's put-if-absent handoff could not replace them: promoted,
/// it answered the old value for every key rewritten or deleted in the gap.
/// It now clears them before it joins again.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_joiner_whose_join_was_abandoned_does_not_keep_that_attempts_copies() {
    let _spin = spin();
    let out = scenario_abandoned_joiner(true).await;
    eprintln!("{out:?}");
    assert!(out.j_promoted, "{out:?}");
    assert!(out.j_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.owners_bad, 0, "{out:?}");
    assert_eq!(
        out.j_stale_rewritten + out.j_resurrected_deleted + out.j_wrong_other,
        0,
        "the joiner serves what the abandoned attempt handed it: {out:?}"
    );
}

/// The same timeline without the abandon: the baseline the test above
/// compares against.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_joiner_whose_join_went_through_serves_the_writes_made_after_it() {
    let _spin = spin();
    let out = scenario_abandoned_joiner(false).await;
    eprintln!("{out:?}");
    assert!(out.j_promoted, "{out:?}");
    assert!(out.j_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.owners_bad, 0, "{out:?}");
    assert_eq!(
        out.j_stale_rewritten + out.j_resurrected_deleted + out.j_wrong_other,
        0,
        "{out:?}"
    );
}

/// Writes `value` to `port`, as a client whose node list is current would:
/// a `W` (this node is not serving the key yet) makes it wait and try
/// again, as an SDK refreshes and retries. Returns the last reply.
async fn set_until_accepted(client: &mut Client, port: u16, key: &str, value: &str) -> String {
    let mut waited = Duration::ZERO;
    loop {
        let reply = client.set(port, key, value).await;
        if reply != "W" || waited >= Duration::from_secs(30) {
            return reply;
        }
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
}

/// How long the join-window scenarios hold the old owners' forward queues
/// before letting them through: a lag a fence must wait out, under the
/// bound it holds a joiner's writes for.
const FORWARD_LAG: Duration = Duration::from_millis(500);

/// How long the join-window scenarios keep the old owners from acting on
/// the joiner's request to close their windows: the stretch a `K` is on
/// its way, in which they still take writes for the keys the joiner took
/// and queue their forwards. Under `FORWARD_LAG`, so a fence that answers
/// before the queues are through lets the joiner take writes they land
/// after.
const CLOSE_LAG: Duration = Duration::from_millis(250);

/// What one run of a forwarding-window overwrite scenario saw.
#[derive(Debug)]
struct WindowOverwriteOutcome {
    /// Keys that move to the node under test, written `v2` by a client
    /// with the old node list (through the old owners, or the new ones if
    /// an old owner refused) and then `v3`, acknowledged, by a client with
    /// the new list.
    keys: usize,
    /// Of those, keys a new owner answers `v2` for once the old owners'
    /// forwards have landed: an older acknowledged write over a newer one.
    rewound: usize,
    /// Keys it answers neither `v2` nor `v3` for.
    other: usize,
}

/// After a join is promoted, an old owner that has not yet adopted the new
/// ring (it learns it from its next heartbeat's answer, up to 5 s later)
/// still takes writes for the keys the joiner took and forwards them to it
/// unconditionally, while clients with the new list write to the joiner
/// directly. A forward that lags lands after a newer direct write and
/// replaces it. (Once it has adopted the ring, an owner the join displaced
/// answers `W` for those keys.) B joined shortly before C, so A's window
/// for B is still open as well; what that does to B is printed, not
/// checked (see the end of the scenario).
///
/// A and B hold the keys (R=2); C joins and is promoted, and A and B's
/// heartbeats and forward queues are held at once. A client with the old
/// list writes `v2` to A and B; then a client with the new list writes `v3`
/// to the new owners. The forward queues go through `FORWARD_LAG` after
/// they were held, whatever the clients are doing, and A and B act on C's
/// request to close their windows after `CLOSE_LAG`. Every key C owns
/// must answer the last acknowledged write, `v3`. The check does not
/// depend on how a fix orders the switch: a refusal is followed the way an
/// SDK follows it, and a write a node holds is waited for.
async fn scenario_join_window_overwrite() -> WindowOverwriteOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let roster2 = roster(dport).await;
    assert_eq!(roster2.len(), 2, "A and B are members: {roster2:?}");
    let (name_a, name_b) = (name_at(&roster2, a), name_at(&roster2, b));
    let keys: Vec<String> = (0..200).map(|i| format!("w{i}")).collect();
    for key in &keys {
        for port in [a, b] {
            assert_eq!(client.set(port, key, "v1").await, "S", "{key}");
        }
    }

    // The members act on C's request to close their windows only once the
    // clients are writing (`CLOSE_LAG`): held from before C starts, since
    // the request goes out the moment C is promoted.
    na.gates.close_window.hold();
    nb.gates.close_window.hold();
    let nc = start_node(&mut pc, dport, Some("node-c"));
    // Catch the promotion in small steps and hold A and B's heartbeats at
    // once: they learn the new ring from a heartbeat's answer, so until
    // they are released they still take writes for the keys C took and
    // forward them. That is the stretch (up to one heartbeat interval in a
    // real cluster) a client with the old list writes in.
    let mut waited = Duration::ZERO;
    while roster(dport).await.len() != 3 {
        assert!(waited < Duration::from_secs(30), "C was never promoted");
        tokio::time::advance(Duration::from_millis(20)).await;
        settle().await;
        waited += Duration::from_millis(20);
    }
    na.gates.heartbeat.hold();
    nb.gates.heartbeat.hold();
    let roster3 = roster(dport).await;
    let name_c = name_at(&roster3, c);
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let port_of = |name: &str| {
        [
            (name_a.as_str(), a),
            (name_b.as_str(), b),
            (name_c.as_str(), c),
        ]
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, p)| *p)
        .unwrap()
    };
    let moved: Vec<(String, Vec<u16>)> = keys
        .iter()
        .filter_map(|key| {
            let owners = ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            owners
                .contains(&name_c.as_str())
                .then(|| (key.clone(), owners.iter().map(|n| port_of(n)).collect()))
        })
        .collect();

    na.gates.forward.hold();
    nb.gates.forward.hold();
    let release = || {
        for node in [&na, &nb] {
            node.gates.forward.release();
            node.gates.heartbeat.release();
            node.gates.close_window.release();
        }
    };
    // The clients write from a task of their own: a node that holds a write
    // (a fence) leaves its reply pending while the clock goes on here.
    let writer = {
        let moved = moved.clone();
        let gates = [Arc::clone(&na.gates), Arc::clone(&nb.gates)];
        tokio::spawn(async move {
            let mut client = Client::new();
            let release = || {
                for gates in &gates {
                    gates.forward.release();
                    gates.heartbeat.release();
                    gates.close_window.release();
                }
            };
            let mut written = Vec::new();
            for (key, new_owners) in &moved {
                // A client with the old list writes to A and B. A node that
                // refuses (`W`) sends it to refresh, and it writes to the
                // new owners instead, as an SDK does.
                let mut refused = false;
                for port in [a, b] {
                    match client.set(port, key, "v2").await.as_str() {
                        "S" => {}
                        "W" => refused = true,
                        other => panic!("{key}: v2 on {port}: {other}"),
                    }
                }
                if refused {
                    for &port in new_owners {
                        assert_eq!(
                            set_until_accepted(&mut client, port, key, "v2").await,
                            "S",
                            "{key}"
                        );
                    }
                }
                // A client with the new list writes v3 after that. If a new
                // owner is not serving the key yet, the old owners must be
                // let through to finish the switch before it will.
                let mut acked = true;
                for &port in new_owners {
                    let mut reply = client.set(port, key, "v3").await;
                    if reply == "W" {
                        release();
                        reply = set_until_accepted(&mut client, port, key, "v3").await;
                    }
                    acked &= reply == "S";
                }
                if acked {
                    written.push(key.clone());
                }
            }
            written
        })
    };
    // A forward in a real cluster lags, it does not stall: the held queues
    // go through FORWARD_LAG after they were held, A first, then B, whatever
    // the clients are doing. A fence that waits for them (with a bound above
    // the lag) sees them drain; a node that takes the newer writes at once
    // has them land after those writes: of the keys whose old owners both
    // forward, the keys B no longer owns (B forwards v2 alone, A forwards v2
    // then v3) are the ones that rewind.
    let started = tokio::time::Instant::now();
    let mut lagging = true;
    while !writer.is_finished() || lagging {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the clients' writes never finished"
        );
        if started.elapsed() >= CLOSE_LAG {
            na.gates.close_window.release();
            nb.gates.close_window.release();
        }
        if lagging && started.elapsed() >= FORWARD_LAG {
            na.gates.forward.release();
            settle().await;
            nb.gates.forward.release();
            lagging = false;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        settle().await;
    }
    let written = writer.await.unwrap();
    run_for(Duration::from_secs(1)).await;
    release();
    run_for(Duration::from_secs(6)).await;

    // C is checked. The owner that stays one (A or B) was itself a joiner
    // a little earlier, with nobody before it but A, and A's window for it
    // is open too: B is counted apart. A forward from A to B that A took
    // before it confirmed C's join can land on B after a newer direct write,
    // and nothing holds B's writes. Its join displaced nobody, so that
    // forward is the only way a client that knows A alone reaches B, and it
    // is not fenced.
    let mut out = WindowOverwriteOutcome {
        keys: written.len(),
        rewound: 0,
        other: 0,
    };
    let mut rewound_elsewhere = 0;
    for (key, new_owners) in moved.iter().filter(|(key, _)| written.contains(key)) {
        match client.value(c, key).await.as_deref() {
            Some("v3") => {}
            Some("v2") => out.rewound += 1,
            _ => out.other += 1,
        }
        for &port in new_owners.iter().filter(|&&port| port != c) {
            if client.value(port, key).await.as_deref() == Some("v2") {
                rewound_elsewhere += 1;
            }
        }
    }
    eprintln!("join window overwrite: {rewound_elsewhere} key(s) rewound on the other new owner");
    disc.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_lagging_forward_from_an_old_owner_does_not_replace_a_newer_write_on_the_joiner() {
    let _spin = spin();
    let out = scenario_join_window_overwrite().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.rewound + out.other,
        0,
        "the joiner holds an older write than the last one acknowledged: {out:?}"
    );
}

/// The same race in a decommission's window, which is longer: a leaving
/// node hands its keys to its entrants, leaves the membership, and keeps
/// serving and forwarding every write for the rest of its drain budget
/// while clients catch up. A client still routing with the older list
/// writes `v2` through it (its forward held); a client with the new list
/// writes `v3` to the new owners; then the leaver's forward is let through.
/// Every entrant must answer the last acknowledged write, `v3`.
async fn scenario_decommission_window_overwrite() -> WindowOverwriteOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let keys: Vec<String> = (0..200).map(|i| format!("x{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let c = pc.number;
    let [name_a, name_b, name_c] = names;
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let port_of = |name: &str| {
        [
            (name_a.as_str(), a),
            (name_b.as_str(), b),
            (name_c.as_str(), c),
        ]
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, p)| *p)
        .unwrap()
    };
    // Keys C owned: their old owners are C and one of A, B; the other one
    // is C's entrant for them.
    let moved: Vec<(String, Vec<u16>, u16)> = keys
        .iter()
        .filter_map(|key| {
            let owners = ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            if !owners.contains(&name_c.as_str()) {
                return None;
            }
            let old: Vec<u16> = owners.iter().map(|n| port_of(n)).collect();
            let entrant = [a, b].into_iter().find(|p| !old.contains(p)).unwrap();
            Some((key.clone(), old, entrant))
        })
        .collect();

    nc.leave.notify_one();
    run_until_members(dport, 2).await;
    // A and B have adopted the ring without C; C is still serving out its
    // drain budget.
    run_for(Duration::from_secs(1)).await;
    assert!(!nc.handle.is_finished(), "C exited before the writes");

    nc.gates.forward.hold();
    let mut written = Vec::new();
    for (key, old_owners, entrant) in &moved {
        // A client with the old list writes to C and the other owner; a
        // refusal sends it to the new owners, A and B.
        let mut refused = false;
        for &port in old_owners {
            match client.set(port, key, "v2").await.as_str() {
                "S" => {}
                "W" => refused = true,
                other => panic!("{key}: v2 on {port}: {other}"),
            }
        }
        if refused {
            for port in [a, b] {
                assert_eq!(
                    set_until_accepted(&mut client, port, key, "v2").await,
                    "S",
                    "{key}"
                );
            }
        }
        // A client with the new list writes v3 to A and B after that.
        let mut acked = true;
        for port in [a, b] {
            let mut reply = client.set(port, key, "v3").await;
            if reply == "W" {
                nc.gates.forward.release();
                reply = set_until_accepted(&mut client, port, key, "v3").await;
            }
            acked &= reply == "S";
        }
        if acked {
            written.push((key.clone(), *entrant));
        }
    }
    run_for(Duration::from_secs(1)).await;
    nc.gates.forward.release();
    run_for(Duration::from_secs(3)).await;

    let mut out = WindowOverwriteOutcome {
        keys: written.len(),
        rewound: 0,
        other: 0,
    };
    for (key, entrant) in &written {
        match client.value(*entrant, key).await.as_deref() {
            Some("v3") => {}
            Some("v2") => out.rewound += 1,
            _ => out.other += 1,
        }
    }
    disc.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_lagging_forward_from_a_leaving_node_does_not_replace_a_newer_write_on_its_entrant() {
    let _spin = spin();
    let out = scenario_decommission_window_overwrite().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.rewound + out.other,
        0,
        "the entrant holds an older write than the last one acknowledged: {out:?}"
    );
}

/// The decommission race from before the leave: a write the leaver takes
/// while it is still listed (its handoff over, its leave not yet sent) is
/// forwarded to the entrant, and that forward can still be on its way once
/// the leave is published and a client with the new list writes the
/// entrant directly. The leaver's forward is held from before the write
/// until the leave is published, or for a second if the leave waits for
/// it; then a client with the new list writes `v3`, and the forward is let
/// through. Every entrant must answer the last acknowledged write, `v3`.
async fn scenario_decommission_pre_leave_forward() -> WindowOverwriteOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let keys: Vec<String> = (0..200).map(|i| format!("p{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let c = pc.number;
    let [name_a, name_b, name_c] = names;
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let port_of = |name: &str| {
        [
            (name_a.as_str(), a),
            (name_b.as_str(), b),
            (name_c.as_str(), c),
        ]
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, p)| *p)
        .unwrap()
    };
    let moved: Vec<(String, Vec<u16>, u16)> = keys
        .iter()
        .filter_map(|key| {
            let owners = ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            if !owners.contains(&name_c.as_str()) {
                return None;
            }
            let old: Vec<u16> = owners.iter().map(|n| port_of(n)).collect();
            let entrant = [a, b].into_iter().find(|p| !old.contains(p)).unwrap();
            Some((key.clone(), old, entrant))
        })
        .collect();

    nc.gates.leave.hold();
    nc.leave.notify_one();
    // The handoff runs; C is still listed and still owns its keys.
    run_for(Duration::from_secs(3)).await;
    assert_eq!(roster(dport).await.len(), 3, "C left before the writes");
    assert!(!nc.handle.is_finished(), "C exited before the writes");

    nc.gates.forward.hold();
    let mut written_v2 = Vec::new();
    for (key, old_owners, entrant) in &moved {
        // A client with the current list writes v2 to C and the other
        // owner; C forwards it to the entrant (held).
        let mut acked = true;
        for &port in old_owners {
            acked &= client.set(port, key, "v2").await == "S";
        }
        if acked {
            written_v2.push((key.clone(), *entrant));
        }
    }

    nc.gates.leave.release();
    // A leave that waits for C's forwards to land is let through within
    // half a second (`roster` itself takes simulated time): the forward
    // lags, it is not lost.
    let until = tokio::time::Instant::now() + Duration::from_millis(500);
    while roster(dport).await.len() != 2 && tokio::time::Instant::now() < until {
        run_for(Duration::from_millis(50)).await;
    }
    if roster(dport).await.len() != 2 {
        nc.gates.forward.release();
    }
    run_until_members(dport, 2).await;

    // A client with the new list writes v3 to A and B.
    let mut written = Vec::new();
    for (key, entrant) in &written_v2 {
        let mut acked = true;
        for port in [a, b] {
            acked &= set_until_accepted(&mut client, port, key, "v3").await == "S";
        }
        if acked {
            written.push((key.clone(), *entrant));
        }
    }
    nc.gates.forward.release();
    run_for(Duration::from_secs(3)).await;

    let mut out = WindowOverwriteOutcome {
        keys: written.len(),
        rewound: 0,
        other: 0,
    };
    for (key, entrant) in &written {
        match client.value(*entrant, key).await.as_deref() {
            Some("v3") => {}
            Some("v2") => out.rewound += 1,
            _ => out.other += 1,
        }
    }
    disc.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_forward_taken_before_the_leave_does_not_replace_a_newer_write_on_the_entrant() {
    let _spin = spin();
    let out = scenario_decommission_pre_leave_forward().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.rewound + out.other,
        0,
        "the entrant holds an older write than the last one acknowledged: {out:?}"
    );
}

/// `incr` as a client with a current node list sends it: a `W` makes it
/// wait and try again, as an SDK refreshes and retries.
async fn incr_until_accepted(client: &mut Client, port: u16, key: &str) -> i64 {
    let mut waited = Duration::ZERO;
    loop {
        match client.incr(port, key, 1).await {
            Ok(value) => return value,
            Err(line) if line == "W" && waited < Duration::from_secs(30) => {
                run_for(Duration::from_millis(250)).await;
                waited += Duration::from_millis(250);
            }
            Err(line) => panic!("{key}: i on {port}: {line}"),
        }
    }
}

/// What one run of the counter rewind scenario saw.
#[derive(Debug)]
struct CounterRewindOutcome {
    /// Counters C took as primary from A and B, each incremented three
    /// times on C (every increment acknowledged), from 1.
    counters: usize,
    /// Counters C answers less than 3 for once Y's forward has landed,
    /// after the second increment was acknowledged at 3.
    rewound: usize,
    /// Counters C does not end at 4: an increment acknowledged and lost.
    lost: usize,
}

/// A join's forwarding window rewinds a counter through an owner that
/// stays one. After C joins and is promoted it is the primary of some
/// counters A and B held, and one of A, B stays their other owner (Y). A
/// client increments on C and writes each result to Y as an ordinary set,
/// as an SDK replicates an increment; Y, inside its forwarding window for
/// C, forwards that set to C unconditionally. If it lands after a later
/// increment on C, the counter goes back, and the next increment builds on
/// the older value. Y answers no `W`: it owns the key under the new ring
/// too, so this stretch is the whole forwarding window, not the heartbeat
/// before the old owners adopt the ring.
///
/// Y's forward is held while the client increments (1 to 2), writes 2 to
/// Y, and increments again (2 to 3) with that result's write to Y still to
/// come, as a pipelined burst sends the next increment before the previous
/// result's replica write; then the forward is let through, and the client
/// increments a third time before writing the outstanding results to Y.
/// Three acknowledged increments from 1 must leave 4 on C.
async fn scenario_join_window_counter_rewind() -> CounterRewindOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let roster2 = roster(dport).await;
    assert_eq!(roster2.len(), 2, "A and B are members: {roster2:?}");
    let (name_a, name_b) = (name_at(&roster2, a), name_at(&roster2, b));
    let keys: Vec<String> = (0..200).map(|i| format!("n{i}")).collect();
    for key in &keys {
        for port in [a, b] {
            assert_eq!(client.set(port, key, "1").await, "S", "{key}");
        }
    }

    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_until_members(dport, 3).await;
    // Every node has adopted the ring with C; the old owners' forwarding
    // windows for C (60 s and up after their handoffs) are still open.
    run_for(Duration::from_secs(6)).await;
    let name_c = name_at(&roster(dport).await, c);
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let counters: Vec<(String, u16)> = keys
        .iter()
        .filter_map(|key| {
            let owners = ring3.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            (owners[0] == name_c.as_str()).then(|| {
                let y = if owners[1] == name_a.as_str() { a } else { b };
                (key.clone(), y)
            })
        })
        .collect();

    na.gates.forward.hold();
    nb.gates.forward.hold();
    let mut outstanding = Vec::new();
    for (key, y) in &counters {
        let first = incr_until_accepted(&mut client, c, key).await;
        assert_eq!(client.set(*y, key, &first.to_string()).await, "S", "{key}");
        let second = incr_until_accepted(&mut client, c, key).await;
        outstanding.push(second);
    }
    na.gates.forward.release();
    nb.gates.forward.release();
    run_for(Duration::from_secs(1)).await;
    let mut out = CounterRewindOutcome {
        counters: counters.len(),
        rewound: 0,
        lost: 0,
    };
    for ((key, y), second) in counters.iter().zip(outstanding) {
        if client.value(c, key).await.as_deref() != Some("3") {
            out.rewound += 1;
        }
        // The burst goes on: the third increment reaches C before the
        // replica writes it is still to send.
        let third = incr_until_accepted(&mut client, c, key).await;
        for result in [second, third] {
            assert_eq!(client.set(*y, key, &result.to_string()).await, "S", "{key}");
        }
    }
    run_for(Duration::from_secs(2)).await;
    for (key, _) in &counters {
        if client.value(c, key).await.as_deref() != Some("4") {
            out.lost += 1;
        }
    }
    disc.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_lagging_forward_of_a_replicated_increment_does_not_rewind_the_counter_on_its_new_primary()
 {
    let _spin = spin();
    let out = scenario_join_window_counter_rewind().await;
    eprintln!("{out:?}");
    assert!(out.counters > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.lost, 0,
        "acknowledged increments were lost on the new primary: {out:?}"
    );
}

/// `cas` as a client sends it: a `W` makes it refresh and send the same
/// condition to the key's primary under the new list, as an SDK does.
async fn cas_until_accepted(
    client: &mut Client,
    mut port: u16,
    primary_now: u16,
    key: &str,
    expected: &str,
    value: &str,
) -> String {
    let mut waited = Duration::ZERO;
    loop {
        let reply = client.cas(port, key, expected, value).await;
        if reply != "W" || waited >= Duration::from_secs(30) {
            return reply;
        }
        port = primary_now;
        run_for(Duration::from_millis(250)).await;
        waited += Duration::from_millis(250);
    }
}

/// What one run of the split-primary scenario saw.
#[derive(Debug)]
struct SplitPrimaryOutcome {
    /// Keys whose primary moved to C, each the subject of two
    /// compare-and-sets against the same value: one by a client with the
    /// old list, one by a client with the new list.
    keys: usize,
    /// Keys where both compare-and-sets were acknowledged as stored: two
    /// winners of one condition.
    both_won: usize,
    /// Keys where neither was.
    neither_won: usize,
}

/// After a join is promoted, the old primary of a key the joiner took
/// still evaluates compare-and-sets for it until it adopts the new ring
/// (from its next heartbeat's answer, up to 5 s later), and the joiner
/// evaluates them from the promotion on. Two clients with different lists
/// can then both win the same condition, one on each node: the old
/// primary's forward of its winner reaches the joiner after the joiner
/// has already judged the other.
///
/// A and B hold the keys (R=2); C joins and is promoted, and A and B's
/// heartbeats and forward queues are held at once (the queues go through
/// `FORWARD_LAG` later). For each key C is now the primary of, a client
/// with the old list replaces `v1` with `old` on the old primary, then a
/// client with the new list replaces `v1` with `new` on C. Exactly one may
/// win. A `W` is followed the way an SDK follows it, and a write a node
/// holds is waited for.
async fn scenario_join_split_primary() -> SplitPrimaryOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let (dport, a, b, c) = (dp.number, pa.number, pb.number, pc.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let roster2 = roster(dport).await;
    assert_eq!(roster2.len(), 2, "A and B are members: {roster2:?}");
    let (name_a, name_b) = (name_at(&roster2, a), name_at(&roster2, b));
    let keys: Vec<String> = (0..200).map(|i| format!("p{i}")).collect();
    for key in &keys {
        for port in [a, b] {
            assert_eq!(client.set(port, key, "v1").await, "S", "{key}");
        }
    }

    // The members act on C's request to close their windows only once the
    // clients are writing (`CLOSE_LAG`): held from before C starts, since
    // the request goes out the moment C is promoted.
    na.gates.close_window.hold();
    nb.gates.close_window.hold();
    let nc = start_node(&mut pc, dport, Some("node-c"));
    let mut waited = Duration::ZERO;
    while roster(dport).await.len() != 3 {
        assert!(waited < Duration::from_secs(30), "C was never promoted");
        tokio::time::advance(Duration::from_millis(20)).await;
        settle().await;
        waited += Duration::from_millis(20);
    }
    na.gates.heartbeat.hold();
    nb.gates.heartbeat.hold();
    na.gates.forward.hold();
    nb.gates.forward.hold();
    let name_c = name_at(&roster(dport).await, c);
    let ring2 = HashRing::new(vec![name_a.clone(), name_b.clone()]);
    let ring3 = HashRing::new(vec![name_a.clone(), name_b.clone(), name_c.clone()]);
    let moved: Vec<(String, u16)> = keys
        .iter()
        .filter_map(|key| {
            let key_bytes = Key::unnamespaced(Bytes::from(key.clone()));
            (ring3.owners(&key_bytes, 2)[0] == name_c.as_str()).then(|| {
                let old_primary = if ring2.owners(&key_bytes, 2)[0] == name_a.as_str() {
                    a
                } else {
                    b
                };
                (key.clone(), old_primary)
            })
        })
        .collect();

    let writer = {
        let moved = moved.clone();
        tokio::spawn(async move {
            let (mut old_list, mut new_list) = (Client::new(), Client::new());
            let mut won = Vec::new();
            for (key, old_primary) in &moved {
                let first =
                    cas_until_accepted(&mut old_list, *old_primary, c, key, "v1", "old").await;
                let second = cas_until_accepted(&mut new_list, c, c, key, "v1", "new").await;
                won.push((first == "S", second == "S"));
            }
            won
        })
    };
    let started = tokio::time::Instant::now();
    let mut lagging = true;
    while !writer.is_finished() || lagging {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the clients' writes never finished"
        );
        if started.elapsed() >= CLOSE_LAG {
            na.gates.close_window.release();
            nb.gates.close_window.release();
        }
        if lagging && started.elapsed() >= FORWARD_LAG {
            na.gates.forward.release();
            settle().await;
            nb.gates.forward.release();
            lagging = false;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        settle().await;
    }
    let won = writer.await.unwrap();
    for node in [&na, &nb] {
        node.gates.heartbeat.release();
    }
    run_for(Duration::from_secs(1)).await;

    let out = SplitPrimaryOutcome {
        keys: won.len(),
        both_won: won
            .iter()
            .filter(|(first, second)| *first && *second)
            .count(),
        neither_won: won
            .iter()
            .filter(|(first, second)| !*first && !*second)
            .count(),
    };
    disc.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn two_clients_with_different_lists_do_not_both_win_one_compare_and_set_across_a_join() {
    let _spin = spin();
    let out = scenario_join_split_primary().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.both_won, out.neither_won),
        (0, 0),
        "a compare-and-set condition had other than one winner: {out:?}"
    );
}

/// What one run of the clear-during-transfer scenario saw.
#[derive(Debug)]
struct ClearDuringTransferOutcome {
    /// Keys written to the old owner, acknowledged, before a clear of their
    /// namespace that returned.
    keys: usize,
    /// Of those, keys the joiner still answers once every forward has
    /// landed: a write the clear should have removed.
    survived: usize,
}

/// A clear an old owner takes while its own transfer to a joiner is still
/// running goes to the joiner on the transfer stream, replayed by the
/// transfer loop (`pending_clears`). The client writes it acknowledged
/// before the clear go to the joiner on the forwarding connection. Nothing
/// orders the two, so a forward that lags lands after the clear and the
/// write survives it on the joiner.
///
/// A holds the keys alone (R=2); C joins, and A's transfer and forward
/// queue are held at once. A client writes `o<m>` in namespace `cn` to A,
/// then clears `cn` on A. A's transfer is let through, and its forward
/// queue `FORWARD_LAG` later, as a forward in a real cluster lags. Once C
/// is promoted it owns every key, and none of the cleared ones may be on
/// it.
async fn scenario_clear_during_transfer() -> ClearDuringTransferOutcome {
    let mut dp = Port::reserve();
    let (mut pa, mut pc) = (Port::reserve(), Port::reserve());
    let (dport, a, c) = (dp.number, pa.number, pc.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    assert_eq!(roster(dport).await.len(), 1, "A is the only member");
    // Something for the transfer to send, so it is still running when the
    // clear comes.
    for i in 0..20 {
        assert_eq!(client.set(a, &format!("k{i}"), "v").await, "S");
    }

    na.gates.transfer.hold();
    na.gates.forward.hold();
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(5)).await;
    assert_eq!(
        roster(dport).await.len(),
        1,
        "C was promoted with A's transfer held"
    );

    let keys: Vec<String> = (0..20).map(|m| format!("o{m}")).collect();
    for key in &keys {
        assert_eq!(client.set_in(a, "cn", key, "old").await, "S", "{key}");
    }
    assert_eq!(client.clear(a, "cn").await, "C", "the clear on A");

    na.gates.transfer.release();
    run_for(FORWARD_LAG).await;
    na.gates.forward.release();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(3)).await;

    let mut out = ClearDuringTransferOutcome {
        keys: keys.len(),
        survived: 0,
    };
    for key in &keys {
        if client.value_in(c, "cn", key).await.is_some() {
            out.survived += 1;
        }
    }
    disc.abort();
    for node in [na, nc] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_clear_taken_during_a_transfer_is_not_overtaken_by_the_writes_acknowledged_before_it() {
    let _spin = spin();
    let out = scenario_clear_during_transfer().await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        out.survived, 0,
        "the joiner holds writes a clear acknowledged after them removed: {out:?}"
    );
}

/// What one run of the evicted-source scenario saw.
#[derive(Debug)]
struct EvictedSourceOutcome {
    /// Keys the joiner owns once promoted.
    keys: usize,
    /// Of those, keys rewritten while the joiner waited that it answers at
    /// the value from before the rewrite.
    stale: usize,
    /// Of those, keys deleted while the joiner waited that it still holds.
    resurrected: usize,
    /// Of those, keys at any other value.
    other: usize,
}

/// A source discovery evicts mid-join gets no `X` when the join is
/// abandoned: discovery sends it only to the sources still registered. Cut
/// off from discovery, it goes on with its handoff, and every copy it sends
/// is put-if-absent. The joiner asks to join again, is told `G`, clears
/// what the earlier attempt handed it and joins again; the evicted source's
/// copies then land in the cleared cache, where the next handoff (which
/// only fills keys the joiner does not hold) cannot replace them.
///
/// A, B and C hold 300 keys at `v1` (R=2). J joins with C's transfer held,
/// then C's heartbeat is held until discovery evicts it, which abandons the
/// join. The client rewrites the even keys to `v2` and deletes the odd ones
/// on the owners it now sees (A and B). With `hold_survivors`, A's and B's
/// transfers are held as well, so that the evicted source's copy reaches
/// the joiner before theirs. J's retried `J` is answered `G`, it clears and
/// joins again, and only then is C's transfer let through (its heartbeat
/// stays held). Once J is promoted none of its keys may be at `v1`.
async fn scenario_evicted_source(hold_survivors: bool) -> EvictedSourceOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pj) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, j) = (dp.number, pj.number);
    let keys: Vec<String> = (0..300).map(|i| format!("q{i}")).collect();
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_for(Duration::from_secs(25)).await;
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_for(Duration::from_secs(25)).await;
    let r = roster(dport).await;
    assert_eq!(r.len(), 3, "A, B and C are members: {r:?}");
    let port_of = |r: &[(String, String)], name: &str| -> u16 {
        let addr = &r.iter().find(|(n, _)| n == name).unwrap().1;
        addr.rsplit(':').next().unwrap().parse().unwrap()
    };
    let owners = |r: &[(String, String)], key: &str| -> Vec<u16> {
        let ring = HashRing::new(r.iter().map(|(n, _)| n.clone()).collect());
        let key = Key::unnamespaced(Bytes::from(key.to_string()));
        ring.owners(&key, 2)
            .into_iter()
            .map(|owner| port_of(r, owner))
            .collect()
    };
    for key in &keys {
        for port in owners(&r, key) {
            assert_eq!(client.set(port, key, "v1").await, "S", "{key}");
        }
    }
    run_for(Duration::from_secs(10)).await;

    nc.gates.transfer.hold();
    let nj = start_node(&mut pj, dport, Some("node-j"));
    run_for(Duration::from_secs(8)).await;
    // C goes silent towards discovery while its transfer is still running.
    nc.gates.heartbeat.hold();
    if hold_survivors {
        na.gates.transfer.hold();
        nb.gates.transfer.hold();
    }
    let mut r = roster(dport).await;
    for _ in 0..200 {
        if !r.iter().any(|(n, _)| n == "node-c") {
            break;
        }
        run_for(Duration::from_millis(250)).await;
        r = roster(dport).await;
    }
    assert_eq!(r.len(), 2, "discovery evicted C: {r:?}");
    for (index, key) in keys.iter().enumerate() {
        for port in owners(&r, key) {
            if index % 2 == 0 {
                assert_eq!(client.set(port, key, "v2").await, "S", "{key}");
            } else {
                client.delete(port, key).await;
            }
        }
    }
    // J's retried `J`, the `G`, the clear and the plain `J`. C's transfer
    // is let through only once J has cleared: before that, the clear would
    // wipe C's copies and the scenario would check nothing.
    for _ in 0..240 {
        if nj.gates.dropped_joins.load(Ordering::SeqCst) > 0 {
            break;
        }
        run_for(Duration::from_millis(250)).await;
    }
    assert_eq!(
        nj.gates.dropped_joins.load(Ordering::SeqCst),
        1,
        "J dropped the abandoned attempt and cleared"
    );
    run_for(Duration::from_secs(2)).await;
    nc.gates.transfer.release();
    run_for(Duration::from_secs(5)).await;
    if hold_survivors {
        na.gates.transfer.release();
        nb.gates.transfer.release();
    }
    let mut promoted = false;
    for _ in 0..360 {
        if roster(dport).await.iter().any(|(n, _)| n == "node-j") {
            promoted = true;
            break;
        }
        run_for(Duration::from_millis(250)).await;
    }
    assert!(promoted, "J was never promoted");
    run_for(Duration::from_secs(2)).await;

    let r = roster(dport).await;
    let mut out = EvictedSourceOutcome {
        keys: 0,
        stale: 0,
        resurrected: 0,
        other: 0,
    };
    for (index, key) in keys.iter().enumerate() {
        if !owners(&r, key).contains(&j) {
            continue;
        }
        out.keys += 1;
        match (index % 2 == 0, client.value(j, key).await.as_deref()) {
            (true, Some("v2")) | (false, None) => {}
            (true, Some("v1")) => out.stale += 1,
            (false, Some("v1")) => out.resurrected += 1,
            _ => out.other += 1,
        }
    }
    disc.abort();
    for node in [na, nb, nc, nj] {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_source_evicted_mid_join_does_not_hand_its_copies_to_the_joiner_that_cleared_them() {
    let _spin = spin();
    let out = scenario_evicted_source(true).await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.stale, out.resurrected, out.other),
        (0, 0, 0),
        "the joiner holds copies from the abandoned attempt: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_source_evicted_mid_join_does_not_bring_back_keys_deleted_while_the_joiner_waited() {
    let _spin = spin();
    let out = scenario_evicted_source(false).await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.stale, out.resurrected, out.other),
        (0, 0, 0),
        "the joiner holds copies from the abandoned attempt: {out:?}"
    );
}

/// What `scenario_evicted_pass` sets A's held re-replication pass going
/// against.
#[derive(Clone, Copy, Debug, PartialEq)]
enum EvictedPass {
    /// A is evicted and the pass let through while A has not been told yet
    /// (its heartbeat still held).
    Unaware,
    /// A is evicted, learns of it and starts over, and the pass is let
    /// through only once A is a member again with its heartbeats answered:
    /// the key the pass read before the reset is still to be sent.
    AfterReset,
    /// No eviction: the client deletes every key on both owners while the
    /// pass is held.
    Control,
    /// No eviction either, but A's heartbeat is held long enough for the
    /// pass to stop for the silence (see `DISCOVERY_SILENCE_LIMIT`), and is
    /// then let through. Nothing is deleted.
    SlowHeartbeat,
    /// No eviction: discovery is stopped for long enough for the pass to
    /// stop for the silence, and restarts. Through its startup grace it
    /// acknowledges heartbeats but refuses the roster fetch the rerun needs.
    /// Nothing is deleted.
    DiscoveryRestart,
    /// As `SlowHeartbeat`, but the pass that runs again is itself held right
    /// before its first send, and the client deletes every key on A and B
    /// meanwhile. A relays each delete to B, as the stopped pass's
    /// forwarding window did, so the copy it had read is refused there.
    RerunDeletes,
    /// A standby discovery replica as well, and the primary stopped for long
    /// enough for the pass to stop, then restarted. The standby goes on
    /// acknowledging A's heartbeats, which do not count: the pass stays
    /// stopped until the primary is back. Nothing is deleted.
    PrimaryOutage,
    /// A standby discovery replica as well, and A cut off from the primary
    /// alone: the primary evicts A while the standby goes on acknowledging
    /// its heartbeats, and the client deletes every key on B.
    CutOffFromPrimary,
    /// As `SlowHeartbeat`, but the stopped pass is held as it ends, before
    /// its run is marked done, while the next heartbeat is acknowledged.
    /// Nothing is deleted.
    StoppedPassEndsLate,
    /// No eviction: one heartbeat goes unacknowledged and the next is
    /// acknowledged, as after a lost ack and the redial that follows at
    /// once. The pass is let through 11 s after the last acknowledged
    /// heartbeat. Nothing is deleted.
    OneLostAck,
}

#[derive(Debug)]
struct EvictPassOutcome {
    /// Deleted keys that B (or A) holds again at the end.
    resurrected_on_b: usize,
    resurrected_on_a: usize,
    /// For `SlowHeartbeat`, `DiscoveryRestart` and `PrimaryOutage`: keys B
    /// is missing at the end.
    missing_on_b: usize,
    /// For `PrimaryOutage`: keys B was missing while the primary was down,
    /// after the pass was let through. For `OneLostAck`: keys B was missing
    /// after the pass was let through, before the next heartbeat was
    /// acknowledged.
    missing_on_b_during_outage: usize,
    /// How many of A's passes stopped for the silence.
    passes_stopped: usize,
}

/// A discovery process on `dport` again, as after a restart.
async fn restart_discovery(dport: u16) -> JoinHandle<()> {
    let listener = TcpListener::bind(("127.0.0.1", dport)).await.unwrap();
    tokio::spawn(async move {
        let r = discovery::run_on_listener(
            listener,
            Duration::from_secs(15),
            Duration::from_secs(15),
            2,
            None,
            None,
            None,
            None,
            discovery::Observer::default(),
        )
        .await;
        eprintln!("discovery (restarted) ended: {r:?}");
    })
}

/// Issue #2383: A, B, C, 200 keys, replication 2. C is killed; A's
/// re-replication pass, which promotes B for the keys A and C held, is held
/// right before its first send, that key's value already read. For the
/// eviction cases A's heartbeat is then held until discovery evicts it, and
/// the client deletes every key on B, their only owner by then. A delete
/// sent straight to B leaves no tombstone there, so a put-if-absent copy
/// from A that lands afterwards brings the key back.
async fn scenario_evicted_pass(case: EvictedPass) -> EvictPassOutcome {
    let mut dp = Port::reserve();
    let mut sp = Port::reserve();
    let sport = sp.number;
    let with_standby = matches!(
        case,
        EvictedPass::PrimaryOutage | EvictedPass::CutOffFromPrimary
    );
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let keys: Vec<String> = (0..200).map(|i| format!("p{i}")).collect();
    let (
        Trio {
            dport,
            mut disc,
            a,
            b,
            names: _,
            nodes: [na, nb, nc],
            mut client,
        },
        standby,
    ) = trio_with(
        &mut dp,
        with_standby.then_some(&mut sp),
        &mut pa,
        &mut pb,
        &mut pc,
        &keys,
    )
    .await;

    na.gates.pass.hold();
    nc.abort();
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(6)).await;

    let mut missing_on_b_during_outage = 0;
    match case {
        EvictedPass::Unaware | EvictedPass::AfterReset | EvictedPass::CutOffFromPrimary => {
            // A goes silent to discovery and is evicted: B is the whole ring.
            na.gates.heartbeat.hold();
            run_until_members(dport, 1).await;
            run_for(Duration::from_secs(5)).await;
            if case == EvictedPass::CutOffFromPrimary {
                assert_eq!(roster(sport).await.len(), 2, "the standby lists A");
            }
            for key in &keys {
                let reply = client.delete(b, key).await;
                assert_ne!(reply, "W", "{key} on B");
            }
        }
        EvictedPass::Control => {
            for key in &keys {
                for port in [a, b] {
                    let reply = client.delete(port, key).await;
                    assert_ne!(reply, "W", "{key} on {port}");
                }
            }
        }
        EvictedPass::SlowHeartbeat
        | EvictedPass::RerunDeletes
        | EvictedPass::StoppedPassEndsLate => {
            // Held half a second after a heartbeat (the nodes share the 5 s
            // phase, see `trio`), so that when the pass is let through 12 s
            // later A has gone 12.5 s without an acknowledged heartbeat,
            // past `DISCOVERY_SILENCE_LIMIT`, while discovery, 13 s after
            // it last heard from A once the pass has stopped, has not
            // reached its 15 s liveness window.
            let heartbeat_phase = na.started;
            while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 500 {
                run_for(Duration::from_millis(250)).await;
            }
            na.gates.heartbeat.hold();
            run_for(Duration::from_secs(11)).await;
        }
        EvictedPass::OneLostAck => {
            // Half a second after a heartbeat, as above: the next one is
            // held, as one whose ack is lost, and the pass is let through
            // 11 s after the last acknowledged one, about where a redial
            // that sends at once after the lost exchange's 5 s brings it.
            let heartbeat_phase = na.started;
            while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 500 {
                run_for(Duration::from_millis(250)).await;
            }
            na.gates.heartbeat.hold();
            run_for(Duration::from_millis(9500)).await;
        }
        EvictedPass::DiscoveryRestart | EvictedPass::PrimaryOutage => {
            // At least 13 s since the last acknowledged heartbeat when the
            // pass is let through, whatever the phase.
            disc.abort();
            run_for(Duration::from_secs(12)).await;
        }
    }
    run_for(Duration::from_secs(1)).await;

    match case {
        EvictedPass::Unaware | EvictedPass::CutOffFromPrimary => {
            na.gates.pass.release();
            run_for(Duration::from_secs(2)).await;
            na.gates.heartbeat.release();
        }
        EvictedPass::AfterReset => {
            na.gates.heartbeat.release();
            // A learns of its eviction and starts over (answers `W`) ...
            let mut waited = Duration::ZERO;
            loop {
                let (line, _) = client.request(a, b"G 2\np0").await;
                if !line.starts_with('V') {
                    break;
                }
                assert!(waited < Duration::from_secs(30), "A never reset");
                run_for(Duration::from_millis(100)).await;
                waited += Duration::from_millis(100);
            }
            // ... joins again, and has a heartbeat acknowledged, so that the
            // silence does not stop the pass: only the reset can.
            run_until_members(dport, 2).await;
            run_for(Duration::from_secs(6)).await;
            na.gates.pass.release();
        }
        EvictedPass::Control => na.gates.pass.release(),
        EvictedPass::SlowHeartbeat => {
            // The pass stops for the silence; the heartbeat that follows is
            // acknowledged (A was never evicted) and runs it again.
            na.gates.pass.release();
            run_for(Duration::from_millis(500)).await;
            assert_eq!(roster(dport).await.len(), 2, "A was evicted");
            na.gates.heartbeat.release();
        }
        EvictedPass::StoppedPassEndsLate => {
            // The pass stops and is held before its run is marked done,
            // while the next heartbeat is acknowledged; then it ends.
            na.gates.pass_end.hold();
            na.gates.pass.release();
            run_for(Duration::from_millis(500)).await;
            assert_eq!(roster(dport).await.len(), 2, "A was evicted");
            assert_eq!(
                na.gates.passes_stopped_for_silence.load(Ordering::SeqCst),
                1,
                "the pass did not stop"
            );
            na.gates.heartbeat.release();
            run_for(Duration::from_secs(6)).await;
            na.gates.pass_end.release();
        }
        EvictedPass::OneLostAck => {
            na.gates.pass.release();
            run_for(Duration::from_millis(500)).await;
            for key in &keys {
                if !client.holds(b, key).await {
                    missing_on_b_during_outage += 1;
                }
            }
            na.gates.heartbeat.release();
        }
        EvictedPass::RerunDeletes => {
            na.gates.pass.release();
            run_for(Duration::from_millis(500)).await;
            assert_eq!(roster(dport).await.len(), 2, "A was evicted");
            // The pass that runs again after the next acknowledged heartbeat
            // reads its first value and is held before sending it.
            na.gates.pass.hold();
            na.gates.heartbeat.release();
            run_for(Duration::from_secs(3)).await;
            for key in &keys {
                for port in [a, b] {
                    let reply = client.delete(port, key).await;
                    assert_ne!(reply, "W", "{key} on {port}");
                }
            }
            run_for(Duration::from_secs(1)).await;
            na.gates.pass.release();
        }
        EvictedPass::DiscoveryRestart | EvictedPass::PrimaryOutage => {
            na.gates.pass.release();
            run_for(Duration::from_millis(500)).await;
            if case == EvictedPass::PrimaryOutage {
                // The standby has acknowledged A's heartbeats all along.
                assert_eq!(roster(sport).await.len(), 2, "the standby lists A and B");
                run_for(Duration::from_secs(5)).await;
                for key in &keys {
                    if !client.holds(b, key).await {
                        missing_on_b_during_outage += 1;
                    }
                }
            }
            // A new discovery process on the same port. `roster` cannot be
            // asked until its startup grace (one liveness window) is over.
            disc = restart_discovery(dport).await;
            run_for(Duration::from_secs(20)).await;
        }
    }
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(20)).await;

    let mut out = EvictPassOutcome {
        resurrected_on_b: 0,
        resurrected_on_a: 0,
        missing_on_b: 0,
        missing_on_b_during_outage,
        passes_stopped: na.gates.passes_stopped_for_silence.load(Ordering::SeqCst),
    };
    for key in &keys {
        let on_b = client.holds(b, key).await;
        if matches!(
            case,
            EvictedPass::SlowHeartbeat
                | EvictedPass::DiscoveryRestart
                | EvictedPass::PrimaryOutage
                | EvictedPass::StoppedPassEndsLate
                | EvictedPass::OneLostAck
        ) {
            if !on_b {
                out.missing_on_b += 1;
            }
            continue;
        }
        if on_b {
            out.resurrected_on_b += 1;
        }
        if client.holds(a, key).await {
            out.resurrected_on_a += 1;
        }
    }
    disc.abort();
    if let Some(standby) = standby {
        standby.abort();
    }
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_not_yet_told_does_not_bring_back_deleted_keys_with_its_pass() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::Unaware).await;
    eprintln!("{out:?}");
    assert_eq!(
        (out.resurrected_on_b, out.resurrected_on_a),
        (0, 0),
        "deleted keys came back: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_that_starts_over_does_not_send_the_key_its_pass_had_read() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::AfterReset).await;
    eprintln!("{out:?}");
    assert_eq!(
        (out.resurrected_on_b, out.resurrected_on_a),
        (0, 0),
        "deleted keys came back: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_pass_held_without_an_eviction_brings_back_no_key_deleted_on_both_owners() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::Control).await;
    eprintln!("{out:?}");
    assert_eq!(
        (out.resurrected_on_b, out.resurrected_on_a),
        (0, 0),
        "deleted keys came back: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_pass_stopped_for_a_slow_heartbeat_runs_again_once_one_is_acknowledged() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::SlowHeartbeat).await;
    eprintln!("{out:?}");
    assert!(out.passes_stopped > 0, "the pass did not stop: {out:?}");
    assert_eq!(out.missing_on_b, 0, "B was left without copies: {out:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_pass_stopped_while_discovery_restarts_runs_again_once_its_startup_grace_ends() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::DiscoveryRestart).await;
    eprintln!("{out:?}");
    assert!(out.passes_stopped > 0, "the pass did not stop: {out:?}");
    assert_eq!(out.missing_on_b, 0, "B was left without copies: {out:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_rerun_of_a_stopped_pass_relays_the_deletes_made_while_it_runs() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::RerunDeletes).await;
    eprintln!("{out:?}");
    assert!(out.passes_stopped > 0, "the pass did not stop: {out:?}");
    assert_eq!(
        (out.resurrected_on_b, out.resurrected_on_a),
        (0, 0),
        "deleted keys came back: {out:?}"
    );
}

/// The availability limit of counting the primary's acknowledgements only:
/// a pass in progress stays stopped while the primary is down, however
/// many standbys acknowledge the node, and runs once the primary is back.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_pass_stopped_while_the_primary_discovery_is_down_waits_for_the_primary() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::PrimaryOutage).await;
    eprintln!("{out:?}");
    assert!(out.passes_stopped > 0, "the pass did not stop: {out:?}");
    assert!(
        out.missing_on_b_during_outage > 0,
        "the pass ran on the standby's acknowledgements: {out:?}"
    );
    assert_eq!(out.missing_on_b, 0, "B was left without copies: {out:?}");
}

/// Why a standby's acknowledgement does not count: replicas do not share
/// state, so the primary evicts a node cut off from it alone while the
/// standby still lists it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_cut_off_from_the_primary_alone_does_not_bring_back_deleted_keys() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::CutOffFromPrimary).await;
    eprintln!("{out:?}");
    assert_eq!(
        (out.resurrected_on_b, out.resurrected_on_a),
        (0, 0),
        "deleted keys came back: {out:?}"
    );
}

/// A heartbeat acknowledged while a stopped pass is still on its way out
/// does not lose the rerun: the pass is flagged only once its run is done,
/// so the rerun the flag queues finds the ring changes the run left behind.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_pass_that_ends_after_the_next_acknowledged_heartbeat_still_runs_again() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::StoppedPassEndsLate).await;
    eprintln!("{out:?}");
    assert_eq!(out.missing_on_b, 0, "B was left without copies: {out:?}");
}

/// One lost heartbeat ack, followed by the redial's acknowledged
/// heartbeat, is not long enough a silence to stop a pass (see
/// `DISCOVERY_SILENCE_LIMIT`).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn one_lost_heartbeat_ack_does_not_stop_a_pass() {
    let _spin = spin();
    let out = scenario_evicted_pass(EvictedPass::OneLostAck).await;
    eprintln!("{out:?}");
    assert_eq!(out.passes_stopped, 0, "the pass stopped: {out:?}");
    assert_eq!(
        out.missing_on_b_during_outage, 0,
        "B was short until the next acknowledged heartbeat: {out:?}"
    );
    assert_eq!(out.missing_on_b, 0, "B was left without copies: {out:?}");
}

/// What `scenario_stopped_pass_and_failed_fetch` saw.
#[derive(Debug)]
struct StoppedAndFailedOutcome {
    /// Keys A holds that B, the only other member at the end, lacks.
    missing_on_b: usize,
    /// How many of A's passes stopped for the silence.
    passes_stopped: usize,
}

/// Issue #2383: A, B, C and D, replication 2. C is killed and A's pass
/// held; D is killed, and A's heartbeat held long enough for the pass to
/// stop for the silence when let through. The heartbeat after it is
/// acknowledged with D gone, so that tick queues a pass of its own, whose
/// roster fetch fails. Both changes are still owed to B.
async fn scenario_stopped_pass_and_failed_fetch() -> StoppedAndFailedOutcome {
    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let keys: Vec<String> = (0..200).map(|i| format!("q{i}")).collect();
    let Trio {
        dport,
        disc,
        a,
        b,
        names: _,
        nodes: [na, nb, nc],
        mut client,
    } = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let nd = start_node(&mut pd, dport, Some("node-d"));
    run_for(Duration::from_secs(25)).await;
    run_until_members(dport, 4).await;
    run_for(Duration::from_secs(70)).await;

    na.gates.pass.hold();
    nc.abort();
    run_until_members(dport, 3).await;
    run_for(Duration::from_secs(6)).await;

    // Half a second after one of A's heartbeats (see `SlowHeartbeat`), D
    // goes; five seconds on, A's heartbeat is held, and the pass is let
    // through 12.5 s after A's last acknowledged heartbeat. Discovery
    // evicts D within 15 s, before A's held heartbeat goes out 13 s after
    // that last one.
    let heartbeat_phase = na.started;
    while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 500 {
        run_for(Duration::from_millis(250)).await;
    }
    nd.abort();
    run_for(Duration::from_secs(5)).await;
    na.gates.heartbeat.hold();
    run_for(Duration::from_secs(12)).await;
    na.gates.pass.release();
    run_for(Duration::from_millis(500)).await;
    assert_eq!(roster(dport).await.len(), 2, "A was evicted, or D was not");
    na.gates
        .failed_rereplication_fetches
        .store(1, Ordering::SeqCst);
    na.gates.heartbeat.release();
    run_for(Duration::from_secs(30)).await;
    assert_eq!(
        na.gates.failed_rereplication_fetches.load(Ordering::SeqCst),
        0,
        "no pass was queued on the acknowledgement with D gone"
    );

    let mut out = StoppedAndFailedOutcome {
        missing_on_b: 0,
        passes_stopped: na.gates.passes_stopped_for_silence.load(Ordering::SeqCst),
    };
    for key in &keys {
        if client.holds(a, key).await && !client.holds(b, key).await {
            out.missing_on_b += 1;
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_stopped_pass_runs_again_when_the_pass_that_took_it_over_fails_its_fetch() {
    let _spin = spin();
    let out = scenario_stopped_pass_and_failed_fetch().await;
    eprintln!("{out:?}");
    assert!(out.passes_stopped > 0, "the pass did not stop: {out:?}");
    assert_eq!(out.missing_on_b, 0, "B was left without copies: {out:?}");
}

/// What `scenario_evicted_drain` sets A's held decommission drain going
/// against.
#[derive(Clone, Copy, Debug, PartialEq)]
enum EvictedDrain {
    /// A's heartbeat is held until discovery evicts it, and the client
    /// deletes or rewrites each of A's keys on B and C; the drain is let
    /// through while A has not been told yet.
    Unaware,
    /// As `Unaware`, but A's heartbeat is let through once discovery has
    /// evicted A, and its redial is answered `G`, seconds before the drain
    /// is let through.
    Told,
    /// No eviction: the client deletes or rewrites each of A's keys on
    /// every owner it has in the three-node ring while the drain is held.
    Control,
    /// No eviction, but A's heartbeat is held long enough for the drain to
    /// pause for the silence (see `DISCOVERY_SILENCE_LIMIT`), and is then
    /// let through before discovery's 15 s liveness window ends. Nothing is
    /// deleted.
    SlowHeartbeat,
    /// No eviction: discovery's liveness window is 60 s, and A's heartbeat
    /// is held from before the drain is let through until A has left, as
    /// through an outage of the primary discovery. Nothing is deleted.
    SilentPastBound,
    /// As `Unaware`, with the drain let through into its pause before the
    /// eviction. Once the client has deleted and rewritten A's keys on B
    /// and C, discovery restarts, and A's heartbeat is let through: the new
    /// process, which has no record of the eviction, registers A again and
    /// acknowledges its heartbeats while the drain still has budget left.
    RestartWhilePaused,
    /// As `RestartWhilePaused`, but the drain is held at its first key
    /// through the whole silence and let through only once the restarted
    /// discovery has acknowledged A's heartbeat: the drain never sees the
    /// silence itself.
    RestartWhileHeld,
}

#[derive(Debug)]
struct EvictedDrainOutcome {
    /// Keys A owns in the three-node ring.
    a_keys: usize,
    deleted: usize,
    rewritten: usize,
    /// Deleted keys B or C holds at the end.
    resurrected: usize,
    /// Rewritten keys B or C answers with the old `v1` at the end.
    reverted: usize,
    /// The same two, just before the drain is let through.
    pre_resurrected: usize,
    pre_reverted: usize,
    /// For `SlowHeartbeat` and `SilentPastBound`: keys missing on B or C
    /// at the end. B and C are the whole ring then, at R=2.
    missing: usize,
    /// For `SilentPastBound`: the drain's left-behind count 4 s after it
    /// was let through (16.5 s into the silence), and how long after its
    /// release discovery stopped listing A.
    left_behind_early: usize,
    left_after_release: Duration,
    /// Members discovery listed when the drain was let through.
    members_at_release: usize,
    left_behind: usize,
    pauses: usize,
    stopped_for_eviction: bool,
    stopped_for_silence: bool,
}

/// Issue #2396: A, B, C, 200 keys, replication 2. A is asked to leave and
/// its drain is held at its first key. For the eviction cases A's heartbeat
/// is held until discovery evicts it, and the client deletes half of A's
/// keys and rewrites the other half to `v2` on B and C, their owners by
/// then; A's cache never sees those writes. The drain's copies are plain
/// writes under the entrant's own token, so once let through they would
/// bring the deleted keys back and put `v1` back over `v2`.
async fn scenario_evicted_drain(case: EvictedDrain) -> EvictedDrainOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let mut dp = Port::reserve();
    let (mut pa, mut pb, mut pc) = (Port::reserve(), Port::reserve(), Port::reserve());
    let keys: Vec<String> = (0..200).map(|i| format!("d{i}")).collect();
    let liveness = if case == EvictedDrain::SilentPastBound {
        Duration::from_secs(60)
    } else {
        Duration::from_secs(15)
    };
    let (
        Trio {
            dport,
            mut disc,
            a,
            b,
            names,
            nodes: [na, nb, nc],
            mut client,
        },
        _,
    ) = trio_with_liveness(&mut dp, None, liveness, &mut pa, &mut pb, &mut pc, &keys).await;
    let c = {
        let r = roster(dport).await;
        let addr = &r.iter().find(|(n, _)| *n == names[2]).unwrap().1;
        addr.rsplit(':').next().unwrap().parse::<u16>().unwrap()
    };
    let ports = [a, b, c];
    let ring3 = HashRing::new(names.to_vec());
    let owners3 = |key: &str| -> Vec<u16> {
        ring3
            .owners(&Key::unnamespaced(Bytes::from(key.to_string())), 2)
            .into_iter()
            .map(|o| ports[names.iter().position(|n| n == o).unwrap()])
            .collect()
    };
    let a_keys: Vec<&String> = keys.iter().filter(|k| owners3(k).contains(&a)).collect();
    // Ten more keys of A's with an 8 s TTL: alive when the drain lists its
    // keys (at most 6 s from here, after the heartbeat phase wait below)
    // and expired by every stop and pause, 12 s or more after the listing.
    // A key gone by its turn is not left behind, and neither is it when the
    // drain stops before its turn: `left_behind` must not count them.
    let expiring: Vec<String> = (0..)
        .map(|i| format!("e{i}"))
        .filter(|k| owners3(k).contains(&a))
        .take(10)
        .collect();
    for key in &expiring {
        assert_eq!(client.set(a, key, "v1").await, "S", "{key}");
        assert_eq!(client.touch(a, key, Some(8)).await, "S", "{key}");
    }

    na.gates.drain_send.hold();
    if case != EvictedDrain::Control {
        // Held half a second after a heartbeat (the nodes share the 5 s
        // phase, see `trio`): A's last acknowledged heartbeat was sent
        // half a second earlier.
        let heartbeat_phase = na.started;
        while (tokio::time::Instant::now() - heartbeat_phase).as_millis() % 5000 != 500 {
            run_for(Duration::from_millis(250)).await;
        }
        na.gates.heartbeat.hold();
    }
    na.leave.notify_one();
    run_for(Duration::from_secs(1)).await;

    let mut deleted = Vec::new();
    let mut rewritten = Vec::new();
    let mut members_at_release = 0;
    let restart = matches!(
        case,
        EvictedDrain::RestartWhilePaused | EvictedDrain::RestartWhileHeld
    );
    match case {
        EvictedDrain::Unaware
        | EvictedDrain::Told
        | EvictedDrain::RestartWhilePaused
        | EvictedDrain::RestartWhileHeld => {
            if case == EvictedDrain::RestartWhilePaused {
                // 12.5 s without an acknowledged heartbeat: the drain
                // pauses at its first key.
                run_for(Duration::from_secs(11)).await;
                na.gates.drain_send.release();
                run_for(Duration::from_millis(500)).await;
                assert!(
                    na.gates.drain_pauses_for_silence.load(Ordering::SeqCst) > 0,
                    "the drain did not pause"
                );
            }
            run_until_members(dport, 2).await;
            if case == EvictedDrain::Told {
                // A's next heartbeat is refused, and its redial is answered
                // `G`.
                na.gates.heartbeat.release();
            }
            run_for(Duration::from_secs(2)).await;
            if restart {
                // Discovery stops before A hears of the eviction: A's held
                // heartbeat fails, and A redials one interval after it.
                members_at_release = 2;
                disc.abort();
                na.gates.heartbeat.release();
            }
            for (i, key) in a_keys.iter().enumerate() {
                for port in [b, c] {
                    if i % 2 == 0 {
                        assert_ne!(client.delete(port, key).await, "W", "{key} on {port}");
                    } else {
                        assert_eq!(client.set(port, key, "v2").await, "S", "{key} on {port}");
                    }
                }
            }
        }
        EvictedDrain::Control => {
            for (i, key) in a_keys.iter().enumerate() {
                for port in owners3(key) {
                    if i % 2 == 0 {
                        assert_ne!(client.delete(port, key).await, "W", "{key} on {port}");
                    } else {
                        assert_eq!(client.set(port, key, "v2").await, "S", "{key} on {port}");
                    }
                }
            }
        }
        EvictedDrain::SlowHeartbeat | EvictedDrain::SilentPastBound => {
            // 12.5 s without an acknowledged heartbeat once let through,
            // past `DISCOVERY_SILENCE_LIMIT`.
            run_for(Duration::from_secs(11)).await;
        }
    }
    let mutated = !matches!(
        case,
        EvictedDrain::SlowHeartbeat | EvictedDrain::SilentPastBound
    );
    if mutated {
        for (i, key) in a_keys.iter().enumerate() {
            if i % 2 == 0 {
                deleted.push((*key).clone());
            } else {
                rewritten.push((*key).clone());
            }
        }
    }
    let mut pre_resurrected = 0;
    let mut pre_reverted = 0;
    if mutated && case != EvictedDrain::Control {
        for key in &deleted {
            if client.holds(b, key).await || client.holds(c, key).await {
                pre_resurrected += 1;
            }
        }
        for key in &rewritten {
            if client.value(b, key).await.as_deref() == Some("v1")
                || client.value(c, key).await.as_deref() == Some("v1")
            {
                pre_reverted += 1;
            }
        }
    }
    if case == EvictedDrain::Told {
        run_for(Duration::from_secs(4)).await;
    }
    if restart {
        // A new discovery process on the same port, with no record of A's
        // eviction. `roster` cannot be asked until its startup grace (one
        // liveness window) is over. A's redial registers A again, and its
        // heartbeats are acknowledged.
        disc = restart_discovery(dport).await;
        run_for(Duration::from_secs(5)).await;
    } else {
        members_at_release = roster(dport).await.len();
    }
    let released = tokio::time::Instant::now();
    na.gates.drain_send.release();
    let mut left_behind_early = 0;
    let mut left_after_release = Duration::ZERO;
    match case {
        EvictedDrain::SlowHeartbeat => {
            // The drain pauses; the heartbeat let through now is the first
            // discovery hears from A in 13 s, inside its 15 s window.
            run_for(Duration::from_millis(500)).await;
            assert_eq!(roster(dport).await.len(), 3, "A was evicted");
            na.gates.heartbeat.release();
        }
        EvictedDrain::SilentPastBound => {
            // Silent until A has left: discovery, with its 60 s window,
            // lists A until its leave.
            run_for(Duration::from_secs(1)).await;
            assert_eq!(roster(dport).await.len(), 3, "A was evicted");
            run_for(Duration::from_secs(3)).await;
            left_behind_early = na.gates.drain_left_behind.load(Ordering::SeqCst);
            run_until_members(dport, 2).await;
            left_after_release = released.elapsed();
            na.gates.heartbeat.release();
        }
        EvictedDrain::RestartWhilePaused | EvictedDrain::RestartWhileHeld => {}
        _ => {
            run_for(Duration::from_secs(1)).await;
            na.gates.heartbeat.release();
        }
    }
    run_for(Duration::from_secs(40)).await;
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(5)).await;

    let mut out = EvictedDrainOutcome {
        a_keys: a_keys.len(),
        deleted: deleted.len(),
        rewritten: rewritten.len(),
        resurrected: 0,
        reverted: 0,
        pre_resurrected,
        pre_reverted,
        missing: 0,
        members_at_release,
        left_behind_early,
        left_after_release,
        left_behind: na.gates.drain_left_behind.load(Ordering::SeqCst),
        pauses: na.gates.drain_pauses_for_silence.load(Ordering::SeqCst),
        stopped_for_eviction: na.gates.drain_stopped_for_eviction.load(Ordering::SeqCst),
        stopped_for_silence: na.gates.drain_stopped_for_silence.load(Ordering::SeqCst),
    };
    for key in &deleted {
        if client.holds(b, key).await || client.holds(c, key).await {
            out.resurrected += 1;
        }
    }
    for key in &rewritten {
        if client.value(b, key).await.as_deref() == Some("v1")
            || client.value(c, key).await.as_deref() == Some("v1")
        {
            out.reverted += 1;
        }
    }
    if !mutated {
        for key in &keys {
            if !client.holds(b, key).await || !client.holds(c, key).await {
                out.missing += 1;
            }
        }
    }
    disc.abort();
    na.abort();
    nb.abort();
    nc.abort();
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_leaver_not_yet_told_does_not_bring_back_deleted_keys_with_its_drain() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::Unaware).await;
    eprintln!("{out:?}");
    assert_eq!(out.deleted + out.rewritten, out.a_keys, "{out:?}");
    assert_eq!(out.members_at_release, 2, "A was not evicted: {out:?}");
    assert_eq!((out.pre_resurrected, out.pre_reverted), (0, 0), "{out:?}");
    // Let through past `DISCOVERY_MIN_LIVENESS` of silence, the drain
    // stopped at its first key without pausing.
    assert!(out.stopped_for_silence, "the drain did not stop: {out:?}");
    assert_eq!(out.pauses, 0, "the drain paused instead: {out:?}");
    assert_eq!(out.left_behind, out.a_keys, "{out:?}");
    assert_eq!(
        (out.resurrected, out.reverted),
        (0, 0),
        "the drain brought back deleted keys or old values: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_leaver_that_was_told_does_not_bring_back_deleted_keys_with_its_drain() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::Told).await;
    eprintln!("{out:?}");
    assert_eq!(out.deleted + out.rewritten, out.a_keys, "{out:?}");
    assert_eq!(out.members_at_release, 2, "A was not evicted: {out:?}");
    assert_eq!((out.pre_resurrected, out.pre_reverted), (0, 0), "{out:?}");
    // The `G` stopped the drain at its first key, before any pause.
    assert!(out.stopped_for_eviction, "the drain did not stop: {out:?}");
    assert_eq!(out.pauses, 0, "the drain paused instead: {out:?}");
    assert_eq!(out.left_behind, out.a_keys, "{out:?}");
    assert_eq!(
        (out.resurrected, out.reverted),
        (0, 0),
        "the drain brought back deleted keys or old values: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_drain_held_without_an_eviction_brings_back_no_key_deleted_on_every_owner() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::Control).await;
    eprintln!("{out:?}");
    assert_eq!(out.deleted + out.rewritten, out.a_keys, "{out:?}");
    assert_eq!(out.members_at_release, 3, "{out:?}");
    assert_eq!((out.pauses, out.left_behind), (0, 0), "{out:?}");
    assert_eq!(
        (out.resurrected, out.reverted),
        (0, 0),
        "the drain brought back deleted keys or old values: {out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_drain_paused_for_a_slow_heartbeat_goes_on_once_one_is_acknowledged() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::SlowHeartbeat).await;
    eprintln!("{out:?}");
    assert_eq!(out.members_at_release, 3, "{out:?}");
    assert!(out.pauses > 0, "the drain did not pause: {out:?}");
    assert!(!out.stopped_for_eviction, "{out:?}");
    assert_eq!(out.left_behind, 0, "the drain left keys behind: {out:?}");
    assert_eq!(out.missing, 0, "keys short of R copies: {out:?}");
}

/// A drain through an outage of the primary discovery pauses only until
/// `DISCOVERY_MIN_LIVENESS` of silence, then stops and leaves at once,
/// well inside its 25 s budget, so the leave keeps its fence and its
/// forwarding window; it used to pause until the deadline.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_drain_silent_past_the_liveness_minimum_stops_and_its_keys_get_their_copies_back() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::SilentPastBound).await;
    eprintln!("{out:?}");
    assert_eq!(out.members_at_release, 3, "{out:?}");
    assert!(out.pauses > 0, "the drain did not pause: {out:?}");
    assert!(!out.stopped_for_eviction, "{out:?}");
    assert!(out.stopped_for_silence, "the drain did not stop: {out:?}");
    assert_eq!(out.left_behind, out.a_keys, "{out:?}");
    // Stopped 15 s into the silence, 2.5 s after its release.
    assert_eq!(
        out.left_behind_early, out.a_keys,
        "the drain was still paused 16.5 s into the silence: {out:?}"
    );
    assert!(
        out.left_after_release < Duration::from_secs(8),
        "A left only at its drain deadline: {out:?}"
    );
    assert_eq!(out.missing, 0, "keys short of R copies: {out:?}");
}

/// A restarted discovery has no record of A's eviction and registers it
/// again; the heartbeat ack that follows comes after `DISCOVERY_MIN_LIVENESS`
/// of silence and must not let the paused drain go on.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_paused_drain_does_not_go_on_after_a_restarted_discovery_registers_the_leaver_again() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::RestartWhilePaused).await;
    eprintln!("{out:?}");
    assert_eq!(out.deleted + out.rewritten, out.a_keys, "{out:?}");
    assert_eq!(out.members_at_release, 2, "A was not evicted: {out:?}");
    assert_eq!((out.pre_resurrected, out.pre_reverted), (0, 0), "{out:?}");
    assert!(out.stopped_for_silence, "the drain did not stop: {out:?}");
    assert_eq!(out.left_behind, out.a_keys, "{out:?}");
    assert_eq!(
        (out.resurrected, out.reverted),
        (0, 0),
        "the drain brought back deleted keys or old values: {out:?}"
    );
}

/// As above, with the drain held through the whole silence: the ack from
/// the restarted discovery has already ended the silence when the drain
/// looks, and the gap before it must still stop the drain.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_drain_held_through_the_silence_does_not_go_on_after_a_restarted_discovery_acks() {
    let _spin = spin();
    let out = scenario_evicted_drain(EvictedDrain::RestartWhileHeld).await;
    eprintln!("{out:?}");
    assert_eq!(out.deleted + out.rewritten, out.a_keys, "{out:?}");
    assert_eq!(out.members_at_release, 2, "A was not evicted: {out:?}");
    assert_eq!((out.pre_resurrected, out.pre_reverted), (0, 0), "{out:?}");
    assert!(out.stopped_for_silence, "the drain did not stop: {out:?}");
    assert_eq!(out.pauses, 0, "the drain paused instead: {out:?}");
    assert_eq!(out.left_behind, out.a_keys, "{out:?}");
    assert_eq!(
        (out.resurrected, out.reverted),
        (0, 0),
        "the drain brought back deleted keys or old values: {out:?}"
    );
}

mod schedules;
mod trace;

async fn run_until_first_promotion(dport: u16, members: usize) -> Vec<(String, String)> {
    for polls in 1..50_000 {
        let listed = roster(dport).await;
        if listed.len() >= members {
            return listed;
        }
        if polls % 100 == 0 {
            tokio::time::advance(Duration::from_millis(20)).await;
        }
    }
    panic!("no joiner was promoted");
}

#[derive(Debug)]
struct BackToBackJoinOutcome {
    moved: usize,
    acked_by_both_old_owners: usize,
    stale_on_joiner: usize,
}

async fn scenario_back_to_back_joins(second_join: bool) -> BackToBackJoinOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let keys: Vec<String> = (0..200).map(|i| format!("bb{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pe) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let e = pe.number;
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pe, &keys).await;
    for node in &trio.nodes {
        node.gates.close_window.hold();
    }
    let (mut p1, mut p2) = (Port::reserve(), Port::reserve());
    let joiner_ports = [p1.number, p2.number];
    let mut joiners = vec![start_node(&mut p1, trio.dport, Some("node-d"))];
    if second_join {
        joiners.push(start_node(&mut p2, trio.dport, Some("node-e")));
    }
    let roster4 = run_until_first_promotion(trio.dport, 4).await;
    for node in &trio.nodes {
        node.gates.transfer.hold();
    }
    assert_eq!(roster4.len(), 4, "{roster4:?}");
    let first_port = joiner_ports
        .into_iter()
        .find(|port| {
            roster4
                .iter()
                .any(|(_, addr)| addr.ends_with(&format!(":{port}")))
        })
        .unwrap();
    let first = name_at(&roster4, first_port);
    tokio::time::advance(Duration::from_millis(100)).await;
    settle().await;
    for node in &trio.nodes {
        node.gates.close_window.release();
    }
    settle().await;

    let old_ring = HashRing::new(trio.names.to_vec());
    let new_ring = HashRing::new(roster4.iter().map(|(name, _)| name.clone()).collect());
    let old_ports = [trio.a, trio.b, e];
    let mut acked = Vec::new();
    let mut moved = 0;
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        if !new_ring.owners(&hashed, 2).contains(&first.as_str()) {
            continue;
        }
        moved += 1;
        let mut all_stored = true;
        for owner in old_ring.owners(&hashed, 2) {
            let port = old_ports[trio.names.iter().position(|n| n == owner).unwrap()];
            all_stored &= trio.client.set(port, key, "v2").await == "S";
        }
        if all_stored {
            acked.push((key.clone(), hashed));
        }
    }

    for node in &trio.nodes {
        node.gates.transfer.release();
    }
    let members = if second_join { 5 } else { 4 };
    run_until_members(trio.dport, members).await;
    run_for(Duration::from_secs(200)).await;
    let final_ring = HashRing::new(
        roster(trio.dport)
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect(),
    );
    let mut stale_on_joiner = 0;
    for (key, hashed) in &acked {
        if final_ring.owners(hashed, 2).contains(&first.as_str())
            && trio.client.value(first_port, key).await.as_deref() != Some("v2")
        {
            stale_on_joiner += 1;
        }
    }
    trio.disc.abort();
    for node in trio.nodes.iter().chain(&joiners) {
        node.abort();
    }
    BackToBackJoinOutcome {
        moved,
        acked_by_both_old_owners: acked.len(),
        stale_on_joiner,
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_both_old_owners_acknowledge_during_back_to_back_joins_reaches_the_first_joiner() {
    let _spin = spin();
    let out = scenario_back_to_back_joins(true).await;
    eprintln!("{out:?}");
    assert!(out.moved > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.acked_by_both_old_owners, out.stale_on_joiner),
        (0, 0),
        "{out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_both_old_owners_acknowledge_after_a_single_join_reaches_the_joiner() {
    let _spin = spin();
    let out = scenario_back_to_back_joins(false).await;
    eprintln!("{out:?}");
    assert!(out.moved > 0, "nothing to check: {out:?}");
    assert_eq!(out.stale_on_joiner, 0, "{out:?}");
}

#[derive(Debug)]
struct WriteDuringFirstHandoffOutcome {
    second_joiner_keys: usize,
    stale_on_first_joiner: usize,
    stale_on_second_joiner: usize,
}

async fn scenario_write_during_the_first_of_two_joins(
    old_owners_transfers_held: Duration,
) -> WriteDuringFirstHandoffOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let keys: Vec<String> = (0..200).map(|i| format!("wf{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pc) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let c = pc.number;
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    trio.nodes[0].gates.transfer.hold();
    for node in &trio.nodes {
        node.gates.forward.hold();
    }
    let (mut pd, mut pe) = (Port::reserve(), Port::reserve());
    let (d, e) = (pd.number, pe.number);
    let nd = start_node(&mut pd, trio.dport, Some("node-d"));
    run_for(Duration::from_millis(500)).await;
    let ne = start_node(&mut pe, trio.dport, Some("node-e"));
    run_for(Duration::from_millis(500)).await;

    let old_ring = HashRing::new(trio.names.to_vec());
    let old_ports = [trio.a, trio.b, c];
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        for owner in old_ring.owners(&hashed, 2) {
            let port = old_ports[trio.names.iter().position(|n| n == owner).unwrap()];
            assert_eq!(trio.client.set(port, key, "v2").await, "S", "{key}");
        }
    }
    trio.nodes[0].gates.transfer.release();
    run_until_first_promotion(trio.dport, 4).await;
    for node in &trio.nodes {
        node.gates.transfer.hold();
    }
    run_for(old_owners_transfers_held).await;
    for node in &trio.nodes {
        node.gates.transfer.release();
    }
    run_for(Duration::from_millis(500)).await;
    for node in &trio.nodes {
        node.gates.forward.release();
    }
    run_until_members(trio.dport, 5).await;
    run_for(Duration::from_secs(10)).await;

    let final_ring = HashRing::new(
        roster(trio.dport)
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect(),
    );
    let mut out = WriteDuringFirstHandoffOutcome {
        second_joiner_keys: 0,
        stale_on_first_joiner: 0,
        stale_on_second_joiner: 0,
    };
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        let owners = final_ring.owners(&hashed, 2);
        if owners.contains(&"node-d") && trio.client.value(d, key).await.as_deref() != Some("v2") {
            out.stale_on_first_joiner += 1;
        }
        if owners.contains(&"node-e") {
            out.second_joiner_keys += 1;
            if trio.client.value(e, key).await.as_deref() != Some("v2") {
                out.stale_on_second_joiner += 1;
            }
        }
    }
    trio.disc.abort();
    for node in trio.nodes.iter().chain([&nd, &ne]) {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_still_queued_for_the_first_joiner_reaches_the_second_one() {
    let _spin = spin();
    let out = scenario_write_during_the_first_of_two_joins(Duration::from_millis(250)).await;
    eprintln!("{out:?}");
    assert!(out.second_joiner_keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.stale_on_first_joiner, out.stale_on_second_joiner),
        (0, 0),
        "{out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_queued_past_the_first_joiners_fence_reaches_the_second_one() {
    let _spin = spin();
    let out = scenario_write_during_the_first_of_two_joins(Duration::from_secs(4)).await;
    eprintln!("{out:?}");
    assert!(out.second_joiner_keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.stale_on_first_joiner, out.stale_on_second_joiner),
        (0, 0),
        "{out:?}"
    );
}

#[derive(Debug)]
struct CountersDuringJoinOutcome {
    keys: usize,
    incremented_on_a_replica: usize,
    cas_won_on_primary_and_replica: usize,
    refused_by_the_primary: usize,
}

async fn scenario_counters_during_a_join(join: bool) -> CountersDuringJoinOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let keys: Vec<String> = (0..200).map(|i| format!("cj{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let c = pc.number;
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let before = HashRing::new(trio.names.to_vec());
    let after = HashRing::new(
        trio.names
            .iter()
            .cloned()
            .chain(["node-d".to_string()])
            .collect(),
    );
    let ports = [trio.a, trio.b, c];
    let port_of = |name: &str| ports[trio.names.iter().position(|n| n == name).unwrap()];
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        for owner in before.owners(&hashed, 2) {
            assert_eq!(trio.client.set(port_of(owner), key, "0").await, "S");
        }
    }
    for node in &trio.nodes {
        node.gates.transfer.hold();
    }
    let joiner = join.then(|| start_node(&mut pd, trio.dport, Some("node-d")));
    run_for(Duration::from_secs(1)).await;

    let mut out = CountersDuringJoinOutcome {
        keys: 0,
        incremented_on_a_replica: 0,
        cas_won_on_primary_and_replica: 0,
        refused_by_the_primary: 0,
    };
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        if !after.owners(&hashed, 2).contains(&"node-d") {
            continue;
        }
        let owners = before.owners(&hashed, 2);
        let (primary, replica) = (port_of(owners[0]), port_of(owners[1]));
        out.keys += 1;
        let on_replica = trio.client.incr(replica, key, 1).await;
        let on_primary = trio.client.incr(primary, key, 1).await;
        out.incremented_on_a_replica += usize::from(on_replica.is_ok());
        out.refused_by_the_primary += usize::from(on_primary != Ok(1));
        let cas_on_replica = trio.client.cas(replica, key, "1", "10").await;
        let cas_on_primary = trio.client.cas(primary, key, "1", "20").await;
        out.cas_won_on_primary_and_replica +=
            usize::from(cas_on_replica == "S" && cas_on_primary == "S");
        out.refused_by_the_primary += usize::from(cas_on_primary != "S");
    }
    trio.disc.abort();
    for node in trio.nodes.iter().chain(&joiner) {
        node.abort();
    }
    out
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn counters_and_cas_run_on_the_primary_alone_while_another_node_joins() {
    let _spin = spin();
    let out = scenario_counters_during_a_join(true).await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (
            out.incremented_on_a_replica,
            out.cas_won_on_primary_and_replica,
            out.refused_by_the_primary
        ),
        (0, 0, 0),
        "{out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn counters_and_cas_run_on_the_primary_alone_with_no_join_under_way() {
    let _spin = spin();
    let out = scenario_counters_during_a_join(false).await;
    eprintln!("{out:?}");
    assert!(out.keys > 0, "nothing to check: {out:?}");
    assert_eq!(
        (out.incremented_on_a_replica, out.refused_by_the_primary),
        (0, 0),
        "{out:?}"
    );
}

#[derive(Debug)]
struct WriteDuringSlowJoinOutcome {
    second_joiner_keys: usize,
    stale_on_second_joiner: usize,
}

async fn scenario_write_while_a_member_finishes_the_join_late(
    second_join_refused_for: Duration,
    write_at: Duration,
    last_transfer_at: Duration,
    old_owners_reconnect: bool,
) -> WriteDuringSlowJoinOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let keys: Vec<String> = (0..200).map(|i| format!("sj{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pc) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let c = pc.number;
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    trio.nodes[0].gates.close_window.hold();
    let (mut pd, mut pe) = (Port::reserve(), Port::reserve());
    let (d, e) = (pd.number, pe.number);
    let nd = start_node(&mut pd, trio.dport, Some("node-d"));
    run_until_members(trio.dport, 4).await;
    nd.gates.transfer.hold();
    let ne = start_node(&mut pe, trio.dport, Some("node-e"));
    let second_join_started = tokio::time::Instant::now();
    run_for(Duration::from_secs(1)).await;
    if old_owners_reconnect {
        for node in &trio.nodes {
            node.gates
                .drop_heartbeat_connection
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    run_for(second_join_refused_for.saturating_sub(second_join_started.elapsed())).await;
    trio.nodes[0].gates.close_window.release();
    run_for(write_at.saturating_sub(second_join_started.elapsed())).await;

    let roster4 = roster(trio.dport).await;
    assert_eq!(roster4.len(), 4, "the second join is over: {roster4:?}");
    let old_names: Vec<String> = roster4.into_iter().map(|(name, _)| name).collect();
    let old_ring = HashRing::new(old_names.clone());
    let new_ring = HashRing::new(
        old_names
            .into_iter()
            .chain(["node-e".to_string()])
            .collect(),
    );
    let ports = [
        ("node-a", trio.a),
        ("node-b", trio.b),
        ("node-c", c),
        ("node-d", d),
    ];
    let port_of = |name: &str| ports.iter().find(|(n, _)| *n == name).unwrap().1;
    let mut second_joiner_keys = Vec::new();
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        if !new_ring.owners(&hashed, 2).contains(&"node-e") {
            continue;
        }
        for owner in old_ring.owners(&hashed, 2) {
            assert_eq!(
                trio.client.set(port_of(owner), key, "v2").await,
                "S",
                "{key}"
            );
        }
        second_joiner_keys.push(key);
    }
    run_for(last_transfer_at.saturating_sub(second_join_started.elapsed())).await;
    nd.gates.transfer.release();
    run_until_members(trio.dport, 5).await;
    run_for(Duration::from_secs(20)).await;

    let mut stale_on_second_joiner = 0;
    for key in &second_joiner_keys {
        if trio.client.value(e, key).await.as_deref() != Some("v2") {
            stale_on_second_joiner += 1;
        }
    }
    trio.disc.abort();
    for node in trio.nodes.iter().chain([&nd, &ne]) {
        node.abort();
    }
    WriteDuringSlowJoinOutcome {
        second_joiner_keys: second_joiner_keys.len(),
        stale_on_second_joiner,
    }
}

fn assert_every_write_reached_the_second_joiner(out: &WriteDuringSlowJoinOutcome) {
    eprintln!("{out:?}");
    assert!(out.second_joiner_keys > 0, "nothing to check: {out:?}");
    assert_eq!(out.stale_on_second_joiner, 0, "{out:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_just_past_the_old_owners_grace_reaches_a_joiner_still_pending() {
    let _spin = spin();
    let out = scenario_write_while_a_member_finishes_the_join_late(
        Duration::from_secs(5),
        Duration::from_millis(62_500),
        Duration::from_secs(64),
        false,
    )
    .await;
    assert_every_write_reached_the_second_joiner(&out);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_long_past_the_old_owners_grace_reaches_a_joiner_still_pending() {
    let _spin = spin();
    let out = scenario_write_while_a_member_finishes_the_join_late(
        Duration::from_secs(25),
        Duration::from_secs(80),
        Duration::from_secs(83),
        false,
    )
    .await;
    assert_every_write_reached_the_second_joiner(&out);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_write_after_the_old_owners_reconnected_to_discovery_reaches_a_joiner_still_pending() {
    let _spin = spin();
    let out = scenario_write_while_a_member_finishes_the_join_late(
        Duration::from_secs(25),
        Duration::from_secs(80),
        Duration::from_secs(83),
        true,
    )
    .await;
    assert_every_write_reached_the_second_joiner(&out);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn old_owners_replace_lost_copies_after_a_joiner_dies_with_the_discovery_that_admitted_it() {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let _spin = spin();
    let keys: Vec<String> = (0..200).map(|i| format!("jl{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pc, mut pd) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    trio.nodes[2].gates.transfer.hold();
    let nd = start_node(&mut pd, trio.dport, Some("node-d"));
    run_for(Duration::from_secs(10)).await;
    assert_eq!(roster(trio.dport).await.len(), 3, "D's join is over");

    trio.disc.abort();
    nd.abort();
    trio.nodes[2].abort();
    settle().await;
    let disc = restart_discovery(trio.dport).await;
    run_for(Duration::from_secs(120)).await;

    let ring_with_joiner = HashRing::new(
        trio.names
            .iter()
            .cloned()
            .chain(["node-d".to_string()])
            .collect(),
    );
    let (mut checked, mut missing) = (0, 0);
    for key in &keys {
        let hashed = Key::unnamespaced(Bytes::from(key.clone()));
        let an_owner_survived = ring_with_joiner
            .owners(&hashed, 2)
            .iter()
            .any(|owner| ["node-a", "node-b"].contains(owner));
        if !an_owner_survived {
            continue;
        }
        checked += 1;
        for port in [trio.a, trio.b] {
            missing += usize::from(!trio.client.holds(port, key).await);
        }
    }
    disc.abort();
    for node in &trio.nodes[..2] {
        node.abort();
    }
    assert!(checked > 0, "nothing to check");
    assert_eq!(
        missing, 0,
        "A and B, the only members left, did not replace the copies lost with C"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_that_rejoins_does_not_keep_the_writes_still_mirrored_to_it() {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let _spin = spin();
    let keys: Vec<String> = (0..200).map(|i| format!("cc{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pc, mut pd, mut pe) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let c = pc.number;
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;
    let (a, b) = (trio.a, trio.b);
    let nd = start_node(&mut pd, trio.dport, Some("node-d"));
    run_until_members(trio.dport, 4).await;
    run_for(Duration::from_secs(20)).await;

    nd.abort();
    run_until_members(trio.dport, 3).await;
    run_for(Duration::from_secs(6)).await;
    let mirror_window_opened = tokio::time::Instant::now();

    trio.nodes[2].gates.heartbeat.hold();
    run_until_members(trio.dport, 2).await;
    trio.nodes[0].gates.transfer.hold();
    trio.nodes[1].gates.transfer.hold();
    let ne = start_node(&mut pe, trio.dport, Some("node-e"));
    trio.nodes[2].gates.heartbeat.release();
    run_for(Duration::from_secs(8)).await;
    for key in &keys {
        for port in [a, b] {
            assert_eq!(trio.client.set(port, key, "v2").await, "S", "{key}");
        }
    }

    run_for(Duration::from_secs(63).saturating_sub(mirror_window_opened.elapsed())).await;
    let (rewritten, deleted) = keys.split_at(keys.len() / 2);
    for port in [a, b] {
        for key in rewritten {
            assert_eq!(trio.client.set(port, key, "v3").await, "S", "{key}");
        }
        for key in deleted {
            assert_ne!(trio.client.delete(port, key).await, "W", "{key}");
        }
    }

    trio.nodes[0].gates.transfer.release();
    trio.nodes[1].gates.transfer.release();
    run_until_members(trio.dport, 4).await;
    run_for(Duration::from_secs(20)).await;

    let members = roster(trio.dport).await;
    let ring = HashRing::new(members.into_iter().map(|(name, _)| name).collect());
    let owned_by_c =
        |key: &&String| ring.is_owner(&Key::unnamespaced(Bytes::from((*key).clone())), "node-c", 2);
    let (mut checked_rewritten, mut stale, mut checked_deleted, mut revived) = (0, 0, 0, 0);
    for key in rewritten.iter().filter(owned_by_c) {
        checked_rewritten += 1;
        stale += usize::from(trio.client.value(c, key).await.as_deref() != Some("v3"));
    }
    for key in deleted.iter().filter(owned_by_c) {
        checked_deleted += 1;
        revived += usize::from(trio.client.holds(c, key).await);
    }

    trio.disc.abort();
    for node in trio.nodes.iter().chain([&ne]) {
        node.abort();
    }
    assert!(
        checked_rewritten > 0 && checked_deleted > 0,
        "nothing to check"
    );
    assert_eq!(
        (stale, revived),
        (0, 0),
        "stale and revived, of {checked_rewritten} rewritten and {checked_deleted} deleted keys"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_standby_keeps_listing_an_evicted_node_once_it_has_rejoined() {
    let _spin = spin();
    let (mut dp, mut sp, mut pa, mut pb, mut pc) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let sport = sp.number;
    let (trio, standby) = trio_with(&mut dp, Some(&mut sp), &mut pa, &mut pb, &mut pc, &[]).await;
    trio.nodes[2].gates.heartbeat.hold();
    run_until_members(trio.dport, 2).await;
    trio.nodes[2].gates.heartbeat.release();
    run_until_members(trio.dport, 3).await;
    run_until_members(sport, 3).await;
    run_for(Duration::from_secs(5)).await;

    let rejoined = tokio::time::Instant::now();
    while rejoined.elapsed() < Duration::from_secs(30) {
        assert_eq!(
            roster(sport).await.len(),
            3,
            "the standby dropped C {}s after it rejoined",
            rejoined.elapsed().as_secs()
        );
        run_for(Duration::from_secs(1)).await;
    }

    trio.disc.abort();
    if let Some(standby) = standby {
        standby.abort();
    }
    for node in &trio.nodes {
        node.abort();
    }
}

fn start_cuttable_relay(
    listener: TcpListener,
    to: u16,
    cut: Arc<std::sync::atomic::AtomicBool>,
    dials_while_cut: Arc<AtomicUsize>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                return;
            };
            let cut = Arc::clone(&cut);
            let dials_while_cut = Arc::clone(&dials_while_cut);
            tokio::spawn(async move {
                if cut.load(Ordering::SeqCst) {
                    dials_while_cut.fetch_add(1, Ordering::SeqCst);
                    let _ = tokio::io::copy(&mut inbound, &mut tokio::io::sink()).await;
                    return;
                }
                let Ok(mut outbound) = TcpStream::connect(("127.0.0.1", to)).await else {
                    return;
                };
                let (mut from_peer, mut to_peer) = inbound.split();
                let (mut from_node, mut to_node) = outbound.split();
                let mut request = [0u8; 16384];
                let mut answer = [0u8; 16384];
                loop {
                    tokio::select! {
                        read = from_peer.read(&mut request) => match read {
                            Ok(n) if n > 0 => {
                                if cut.load(Ordering::SeqCst) {
                                    std::future::pending::<()>().await;
                                }
                                if to_node.write_all(&request[..n]).await.is_err() {
                                    return;
                                }
                            }
                            _ => return,
                        },
                        read = from_node.read(&mut answer) => match read {
                            Ok(n) if n > 0 => {
                                if to_peer.write_all(&answer[..n]).await.is_err() {
                                    return;
                                }
                            }
                            _ => return,
                        },
                    }
                }
            });
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum WindowQueue {
    TargetEvicted,
    SenderEvicted,
    SenderEvictedAfterTheWindow,
    TargetCutOffButNeverEvicted,
}

#[derive(Debug)]
struct WindowQueueOutcome {
    keys: usize,
    dials_while_cut: usize,
    old_on_target: usize,
    new_on_target: usize,
}

async fn scenario_writes_queued_for_a_promoted_owner_that_stops_answering(
    case: WindowQueue,
) -> WindowQueueOutcome {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let members = ["node-a", "node-b", "node-c"].map(str::to_string);
    let ring = HashRing::new(members.to_vec());
    let keys: Vec<String> = (0..400)
        .map(|i| format!("q{i}"))
        .filter(|key| {
            let owners = ring.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2);
            !owners.contains(&"node-b")
        })
        .take(60)
        .collect();

    let (mut dp, mut pa, mut pb, mut pb_behind, mut pc) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let b = pb_behind.number;
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dials = Arc::new(AtomicUsize::new(0));
    let relay = start_cuttable_relay(pb.take_listener(), b, Arc::clone(&cut), Arc::clone(&dials));
    let mut advertised = Port {
        number: pb.number,
        listener: pb_behind.listener.take(),
    };
    let Trio {
        dport,
        disc,
        a,
        nodes: [na, nb, nc],
        mut client,
        ..
    } = trio(&mut dp, &mut pa, &mut advertised, &mut pc, &keys).await;

    nc.abort();
    run_until_members(dport, 2).await;
    let until_the_cut = match case {
        WindowQueue::SenderEvictedAfterTheWindow => 57,
        _ => 8,
    };
    run_for(Duration::from_secs(until_the_cut)).await;

    cut.store(true, Ordering::SeqCst);
    for key in &keys {
        assert_eq!(client.set(a, key, "old").await, "S");
    }
    let (silent, listed) = match case {
        WindowQueue::SenderEvicted | WindowQueue::SenderEvictedAfterTheWindow => (Some(&na), b),
        WindowQueue::TargetEvicted => (Some(&nb), a),
        WindowQueue::TargetCutOffButNeverEvicted => (None, a),
    };
    if let Some(silent) = silent {
        silent.gates.heartbeat.hold();
        run_for(Duration::from_secs(9)).await;
        assert_eq!(client.set(a, &keys[0], "old").await, "S");
        run_until_members(dport, 1).await;
        run_for(Duration::from_secs(10)).await;
        for key in &keys {
            assert_eq!(client.set(listed, key, "new").await, "S");
        }
    } else {
        run_for(Duration::from_secs(15)).await;
    }
    let dials_while_cut = dials.load(Ordering::SeqCst);

    cut.store(false, Ordering::SeqCst);
    if let Some(silent) = silent {
        silent.gates.heartbeat.release();
    }
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(60)).await;

    let mut out = WindowQueueOutcome {
        keys: keys.len(),
        dials_while_cut,
        old_on_target: 0,
        new_on_target: 0,
    };
    for key in &keys {
        match client.value(b, key).await.as_deref() {
            Some("old") => out.old_on_target += 1,
            Some("new") => out.new_on_target += 1,
            other => eprintln!("{key} on B: {other:?}"),
        }
    }
    disc.abort();
    relay.abort();
    for node in [&na, &nb] {
        node.abort();
    }
    out
}

async fn queued_writes_outcome(case: WindowQueue) -> WindowQueueOutcome {
    let _spin = spin();
    let out = scenario_writes_queued_for_a_promoted_owner_that_stops_answering(case).await;
    eprintln!("{case:?}: {out:?}");
    assert!(out.dials_while_cut > 0, "nothing was queued: {out:?}");
    out
}

async fn assert_nothing_queued_overwrites(case: WindowQueue) {
    let out = queued_writes_outcome(case).await;
    assert_eq!(
        (out.old_on_target, out.new_on_target),
        (0, out.keys),
        "{out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_queued_for_an_evicted_owner_do_not_reach_it_after_it_rejoins() {
    assert_nothing_queued_overwrites(WindowQueue::TargetEvicted).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_an_evicted_sender_had_queued_do_not_go_out_after_it_rejoins() {
    assert_nothing_queued_overwrites(WindowQueue::SenderEvicted).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_an_evicted_sender_had_queued_past_the_window_do_not_go_out_after_it_rejoins() {
    assert_nothing_queued_overwrites(WindowQueue::SenderEvictedAfterTheWindow).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_queued_for_an_owner_that_stays_a_member_reach_it_once_it_answers() {
    let out = queued_writes_outcome(WindowQueue::TargetCutOffButNeverEvicted).await;
    assert_eq!(out.old_on_target, out.keys, "{out:?}");
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum JoinWindowQueue {
    SenderEvicted,
    SenderEvictedAfterTheWindow,
    TargetEvictedAfterTheWindow,
    TargetCutOffButNeverEvicted,
}

async fn scenario_writes_queued_for_a_joiner_that_stops_answering(
    case: JoinWindowQueue,
) -> WindowQueueOutcome {
    let keys: Vec<String> = (0..60).map(|i| format!("jw{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pb_behind) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b) = (dp.number, pa.number, pb_behind.number);
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dials = Arc::new(AtomicUsize::new(0));
    let relay = start_cuttable_relay(pb.take_listener(), b, Arc::clone(&cut), Arc::clone(&dials));
    let mut advertised = Port {
        number: pb.number,
        listener: pb_behind.listener.take(),
    };
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut advertised, dport, Some("node-b"));
    run_until_members(dport, 2).await;
    let until_the_cut = match case {
        JoinWindowQueue::SenderEvictedAfterTheWindow
        | JoinWindowQueue::TargetEvictedAfterTheWindow => 50,
        JoinWindowQueue::SenderEvicted | JoinWindowQueue::TargetCutOffButNeverEvicted => 8,
    };
    run_for(Duration::from_secs(until_the_cut)).await;
    for key in &keys {
        for port in [a, b] {
            assert_eq!(client.set(port, key, "v1").await, "S");
        }
    }
    run_for(Duration::from_secs(1)).await;

    cut.store(true, Ordering::SeqCst);
    let (silent, listed) = match case {
        JoinWindowQueue::SenderEvicted | JoinWindowQueue::SenderEvictedAfterTheWindow => {
            (Some(&na), b)
        }
        JoinWindowQueue::TargetEvictedAfterTheWindow => (Some(&nb), a),
        JoinWindowQueue::TargetCutOffButNeverEvicted => (None, a),
    };
    if let Some(silent) = silent {
        silent.gates.heartbeat.hold();
    }
    for key in &keys {
        assert_eq!(client.set(a, key, "old").await, "S");
    }
    if silent.is_some() {
        run_for(Duration::from_secs(9)).await;
        assert_eq!(client.set(a, "other-traffic", "x").await, "S");
        run_until_members(dport, 1).await;
        run_for(Duration::from_secs(10)).await;
        for key in &keys {
            assert_eq!(client.set(listed, key, "new").await, "S");
        }
        assert_eq!(client.set(a, "traffic-past-the-window", "x").await, "S");
    } else {
        run_for(Duration::from_secs(15)).await;
    }
    let dials_while_cut = dials.load(Ordering::SeqCst);

    cut.store(false, Ordering::SeqCst);
    if let Some(silent) = silent {
        silent.gates.heartbeat.release();
    }
    run_until_members(dport, 2).await;
    run_for(Duration::from_secs(60)).await;

    let mut out = WindowQueueOutcome {
        keys: keys.len(),
        dials_while_cut,
        old_on_target: 0,
        new_on_target: 0,
    };
    for key in &keys {
        match client.value(b, key).await.as_deref() {
            Some("old") => out.old_on_target += 1,
            Some("new") => out.new_on_target += 1,
            other => eprintln!("{key} on B: {other:?}"),
        }
    }
    disc.abort();
    relay.abort();
    for node in [&na, &nb] {
        node.abort();
    }
    out
}

async fn join_window_outcome(case: JoinWindowQueue) -> WindowQueueOutcome {
    let _spin = spin();
    let out = scenario_writes_queued_for_a_joiner_that_stops_answering(case).await;
    eprintln!("{case:?}: {out:?}");
    assert!(out.dials_while_cut > 0, "nothing was queued: {out:?}");
    out
}

async fn assert_nothing_queued_for_a_joiner_overwrites(case: JoinWindowQueue) {
    let out = join_window_outcome(case).await;
    assert_eq!(
        (out.old_on_target, out.new_on_target),
        (0, out.keys),
        "{out:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_an_evicted_sender_had_queued_for_a_joiner_do_not_go_out_after_it_rejoins() {
    assert_nothing_queued_for_a_joiner_overwrites(JoinWindowQueue::SenderEvicted).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_an_evicted_sender_had_queued_for_a_joiner_past_its_window_do_not_go_out_after_it_rejoins()
 {
    assert_nothing_queued_for_a_joiner_overwrites(JoinWindowQueue::SenderEvictedAfterTheWindow)
        .await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_queued_for_a_joiner_evicted_past_its_window_do_not_reach_it_after_it_rejoins() {
    assert_nothing_queued_for_a_joiner_overwrites(JoinWindowQueue::TargetEvictedAfterTheWindow)
        .await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn writes_queued_for_a_joiner_that_stays_a_member_reach_it_once_it_answers() {
    let out = join_window_outcome(JoinWindowQueue::TargetCutOffButNeverEvicted).await;
    assert_eq!(out.old_on_target, out.keys, "{out:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_that_rejoins_keeps_the_copies_a_handoff_it_had_completed_took_from_it() {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let _spin = spin();
    let keys: Vec<String> = (0..300).map(|i| format!("ss{i}")).collect();
    let (mut dp, mut pa, mut pb, mut pc, mut pj) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let c = pc.number;
    let mut trio = trio(&mut dp, &mut pa, &mut pb, &mut pc, &keys).await;

    trio.nodes[0].gates.transfer.hold();
    let nj = start_node(&mut pj, trio.dport, Some("node-j"));
    run_for(Duration::from_secs(3)).await;
    trio.nodes[2].gates.heartbeat.hold();
    run_until_members(trio.dport, 2).await;
    trio.nodes[0].gates.transfer.release();
    run_until_members(trio.dport, 3).await;

    trio.nodes[1].leave.notify_one();
    run_until_gone(&trio.nodes[1], "B").await;

    trio.nodes[2].gates.heartbeat.release();
    run_until_members(trio.dport, 3).await;
    run_for(Duration::from_secs(20)).await;

    let members = roster(trio.dport).await;
    let ring = HashRing::new(members.into_iter().map(|(name, _)| name).collect());
    let (mut checked, mut missing) = (0, 0);
    for key in &keys {
        if ring.is_owner(&Key::unnamespaced(Bytes::from(key.clone())), "node-c", 2) {
            checked += 1;
            missing += usize::from(!trio.client.holds(c, key).await);
        }
    }

    trio.disc.abort();
    for node in trio.nodes.iter().chain([&nj]) {
        node.abort();
    }
    assert!(checked > 0, "nothing to check");
    assert_eq!(missing, 0, "missing on C, of the {checked} keys it owns");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_evicted_node_that_rejoins_does_not_rewind_counters_on_a_node_that_joined_before_it_left()
 {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let _spin = spin();
    let (mut dp, mut pa, mut pb, mut pc) = (
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
        Port::reserve(),
    );
    let (dport, a, b) = (dp.number, pa.number, pb.number);
    let disc = start_discovery(&mut dp, Duration::from_secs(15));
    settle().await;
    let mut client = Client::new();
    let na = start_node(&mut pa, dport, Some("node-a"));
    run_for(Duration::from_secs(20)).await;
    let nb = start_node(&mut pb, dport, Some("node-b"));
    run_until_members(dport, 2).await;
    let b_joined = tokio::time::Instant::now();
    let nc = start_node(&mut pc, dport, Some("node-c"));
    run_until_members(dport, 3).await;

    na.gates.heartbeat.hold();
    run_until_members(dport, 2).await;
    na.gates.heartbeat.release();
    run_until_members(dport, 3).await;
    run_for(Duration::from_secs(6)).await;

    let ring = HashRing::new(["node-a", "node-b", "node-c"].map(String::from).to_vec());
    let counters: Vec<String> = (0..200)
        .map(|i| format!("n{i}"))
        .filter(|key| {
            ring.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) == ["node-b", "node-a"]
        })
        .collect();
    for key in &counters {
        for port in [b, a] {
            assert_eq!(client.set(port, key, "1").await, "S", "{key}");
        }
    }
    run_for(Duration::from_secs(1)).await;

    na.gates.forward.hold();
    for key in &counters {
        let first = incr_until_accepted(&mut client, b, key).await;
        assert_eq!(client.set(a, key, &first.to_string()).await, "S", "{key}");
        incr_until_accepted(&mut client, b, key).await;
    }
    na.gates.forward.release();
    run_for(Duration::from_secs(1)).await;
    assert!(
        b_joined.elapsed() < Duration::from_secs(60),
        "A's forwarding window for B had closed by itself"
    );

    let mut rewound = 0;
    for key in &counters {
        rewound += usize::from(client.value(b, key).await.as_deref() != Some("3"));
    }
    disc.abort();
    for node in [na, nb, nc] {
        node.abort();
    }
    assert!(!counters.is_empty(), "nothing to check");
    assert_eq!(rewound, 0, "rewound on B, of {} counters", counters.len());
}

struct LeaverOwingAPass {
    trio: Trio,
    ports: [Port; 4],
    keys: Vec<String>,
    only_on_the_leaver: usize,
}

impl LeaverOwingAPass {
    async fn start() -> Self {
        use crate::hash_ring::HashRing;
        use crate::key::Key;

        let mut ports = std::array::from_fn(|_| Port::reserve());
        let [dp, pa, pb, pc] = &mut ports;
        let keys: Vec<String> = (0..200).map(|i| format!("o{i}")).collect();
        let trio = trio(dp, pa, pb, pc, &keys).await;
        let ring = HashRing::new(trio.names.to_vec());
        let only_on_the_leaver = keys
            .iter()
            .filter(|key| {
                let owners = ring.owners(&Key::unnamespaced(Bytes::from((*key).clone())), 2);
                !owners.contains(&trio.names[1].as_str())
            })
            .count();
        assert!(only_on_the_leaver > 0, "nothing to check");
        Self {
            trio,
            ports,
            keys,
            only_on_the_leaver,
        }
    }

    fn leaver(&self) -> &Node {
        &self.trio.nodes[0]
    }

    async fn evict_c_and_let_the_leaver_adopt_it(&self) {
        self.trio.nodes[2].abort();
        run_until_members(self.trio.dport, 2).await;
        run_for(Duration::from_secs(6)).await;
    }

    async fn missing_on_b_once_the_leaver_is_gone(mut self) -> usize {
        run_until_gone(&self.trio.nodes[0], "A").await;
        run_for(Duration::from_secs(10)).await;
        let mut missing = 0;
        for key in &self.keys {
            missing += usize::from(!self.trio.client.holds(self.trio.b, key).await);
        }
        self.trio.disc.abort();
        for node in &self.trio.nodes {
            node.abort();
        }
        drop(self.ports);
        missing
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_waits_for_the_pass_an_eviction_started() {
    let _spin = spin();
    let scenario = LeaverOwingAPass::start().await;
    scenario.leaver().gates.pass.hold();
    scenario.evict_c_and_let_the_leaver_adopt_it().await;
    scenario.leaver().leave.notify_one();
    run_for(Duration::from_secs(3)).await;
    scenario.leaver().gates.pass.release();
    let gates = Arc::clone(&scenario.leaver().gates);
    assert_eq!(scenario.missing_on_b_once_the_leaver_is_gone().await, 0);
    assert_eq!(
        gates.drain_rereplication_unfinished.load(Ordering::SeqCst),
        0
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_covers_an_eviction_the_node_had_not_heard_of() {
    let _spin = spin();
    let scenario = LeaverOwingAPass::start().await;
    scenario.trio.nodes[2].abort();
    run_for(Duration::from_secs(8)).await;
    scenario.leaver().gates.heartbeat.hold();
    assert_eq!(roster(scenario.trio.dport).await.len(), 3);
    run_until_members(scenario.trio.dport, 2).await;
    scenario.leaver().leave.notify_one();
    run_for(Duration::from_millis(250)).await;
    scenario.leaver().gates.heartbeat.release();
    assert_eq!(scenario.missing_on_b_once_the_leaver_is_gone().await, 0);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_runs_the_pass_whose_roster_fetch_had_failed() {
    let _spin = spin();
    let scenario = LeaverOwingAPass::start().await;
    let fetches = &scenario.leaver().gates.failed_rereplication_fetches;
    fetches.store(1, Ordering::SeqCst);
    scenario.evict_c_and_let_the_leaver_adopt_it().await;
    assert_eq!(
        scenario
            .leaver()
            .gates
            .failed_rereplication_fetches
            .load(Ordering::SeqCst),
        0
    );
    scenario.leaver().leave.notify_one();
    assert_eq!(scenario.missing_on_b_once_the_leaver_is_gone().await, 0);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_reruns_its_pass_after_a_silence_from_discovery() {
    let _spin = spin();
    let scenario = LeaverOwingAPass::start().await;
    let leaver = scenario.leaver();
    leaver
        .gates
        .failed_rereplication_fetches
        .store(1, Ordering::SeqCst);
    scenario.evict_c_and_let_the_leaver_adopt_it().await;
    while leaver.started.elapsed().as_millis() % 5000 != 500 {
        run_for(Duration::from_millis(250)).await;
    }
    leaver.gates.pass.hold();
    leaver.gates.heartbeat.hold();
    leaver.leave.notify_one();
    run_for(Duration::from_secs(12)).await;
    leaver.gates.pass.release();
    run_for(Duration::from_millis(250)).await;
    assert_eq!(
        leaver
            .gates
            .passes_stopped_for_silence
            .load(Ordering::SeqCst),
        1
    );
    leaver.gates.heartbeat.release();
    assert_eq!(scenario.missing_on_b_once_the_leaver_is_gone().await, 0);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_counts_the_entries_of_a_pass_that_outlasts_the_drain_budget() {
    let _spin = spin();
    let scenario = LeaverOwingAPass::start().await;
    scenario.leaver().gates.pass.hold();
    scenario.evict_c_and_let_the_leaver_adopt_it().await;
    scenario.leaver().leave.notify_one();
    let gates = Arc::clone(&scenario.leaver().gates);
    let owed = scenario.only_on_the_leaver;
    run_for(Duration::from_secs(22)).await;
    assert_eq!(
        roster(scenario.trio.dport).await.len(),
        1,
        "the wait left no budget for the leave"
    );
    assert!(!scenario.leaver().handle.is_finished());
    assert_eq!(scenario.missing_on_b_once_the_leaver_is_gone().await, owed);
    assert_eq!(
        gates.drain_rereplication_unfinished.load(Ordering::SeqCst),
        owed
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_leave_after_an_eviction_leaves_every_key_on_both_of_its_owners() {
    use crate::hash_ring::HashRing;
    use crate::key::Key;

    let _spin = spin();
    let mut scenario = LeaverOwingAPass::start().await;
    let mut pd = Port::reserve();
    let nd = start_node(&mut pd, scenario.trio.dport, Some("node-d"));
    run_until_members(scenario.trio.dport, 4).await;
    run_for(Duration::from_secs(70)).await;
    scenario.leaver().gates.pass.hold();
    scenario.trio.nodes[2].abort();
    run_until_members(scenario.trio.dport, 3).await;
    run_for(Duration::from_secs(6)).await;
    scenario.leaver().leave.notify_one();
    run_for(Duration::from_secs(1)).await;
    scenario.leaver().gates.pass.release();
    run_until_gone(scenario.leaver(), "A").await;
    run_for(Duration::from_secs(10)).await;

    let name_b = scenario.trio.names[1].clone();
    let ring = HashRing::new(vec![name_b.clone(), "node-d".to_string()]);
    let mut missing = 0;
    for key in &scenario.keys {
        for owner in ring.owners(&Key::unnamespaced(Bytes::from(key.clone())), 2) {
            let port = if owner == name_b {
                scenario.trio.b
            } else {
                pd.number
            };
            missing += usize::from(!scenario.trio.client.holds(port, key).await);
        }
    }
    scenario.trio.disc.abort();
    nd.abort();
    for node in &scenario.trio.nodes {
        node.abort();
    }
    assert_eq!(missing, 0);
}
