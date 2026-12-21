//! Randomly generated runs of one membership change (a join, or a
//! decommission), each checked against `CopyLifecycle.tla`: a seed picks the
//! change, the key, which gates are held on which node and for how long, and
//! a sequence of client writes to the key, each sent by the old list or,
//! once discovery has published the change, by either. Every run stays
//! inside what the model covers, so any trace TLC cannot explain is a
//! divergence of the code (or of the recording) from the model.
//!
//! Left out, though the model has them: clears (a forwarded clear goes on
//! to every joiner still inside its grace, whatever the key, which the
//! model's one key does not show), a second join reaching the sources, a
//! join's rollback, and re-replication copies reaching a source that held
//! nothing. The fixed scenarios in `sim::trace` cover those.

use super::*;

/// splitmix64, as `sim::schedules` draws its schedules.
struct Draw(u64);

impl Draw {
    fn next(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        (z ^ (z >> 31)) % bound
    }

    fn chance(&mut self, one_in: u64) -> bool {
        self.next(one_in) == 0
    }

    fn within(&mut self, range: std::ops::Range<u64>) -> u64 {
        range.start + self.next(range.end - range.start)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gate {
    Transfer,
    Forward,
    CloseWindow,
    Leave,
    DrainSend,
    Pass,
}

impl Gate {
    fn of(self, gates: &SimGates) -> &server::Gate {
        match self {
            Gate::Transfer => &gates.transfer,
            Gate::Forward => &gates.forward,
            Gate::CloseWindow => &gates.close_window,
            Gate::Leave => &gates.leave,
            Gate::DrainSend => &gates.drain_send,
            Gate::Pass => &gates.pass,
        }
    }
}

/// A gate held on the node of a role, `at` ms into the change, for
/// `millis` ms.
#[derive(Debug, Clone, Copy)]
struct Hold {
    role: Role,
    gate: Gate,
    at: u64,
    millis: u64,
}

/// A node by its part in the change: the leaver, or the key's old owner
/// of that rank (the join's sources), or the members other than the
/// leaver, by name order.
#[derive(Debug, Clone, Copy)]
enum Role {
    Leaver,
    Source(usize),
    Survivor(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Set,
    Delete,
}

#[derive(Debug, Clone, Copy)]
struct Write {
    delay: u64,
    kind: Kind,
    new_list: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Join,
    /// With `evict`, the leaver's heartbeats are held from the start of the
    /// leave, so discovery evicts it mid-drain unless the leave is out
    /// first.
    Leave {
        evict: bool,
    },
}

#[derive(Debug, Clone)]
struct Schedule {
    change: Change,
    prefix: String,
    holds: Vec<Hold>,
    writes: Vec<Write>,
}

const MEMBERS: [&str; 3] = ["node-a", "node-b", "node-c"];
const JOINER: &str = "node-j";
const WITH_JOINER: [&str; 4] = ["node-a", "node-b", "node-c", "node-j"];
const LEAVER: &str = "node-a";

fn schedule(seed: u64) -> Schedule {
    let mut draw = Draw(seed);
    let change = if draw.chance(2) {
        Change::Join
    } else {
        Change::Leave {
            evict: draw.chance(4),
        }
    };
    let mut holds = Vec::new();
    // The handoff of one key takes milliseconds, so a hold that is to
    // catch it starts with the change.
    match change {
        Change::Join => {
            for source in 0..REPLICATION {
                let role = Role::Source(source);
                if draw.chance(2) {
                    let millis = draw.within(1_000..10_000);
                    holds.push(Hold {
                        role,
                        gate: Gate::Transfer,
                        at: 0,
                        millis,
                    });
                }
                if draw.chance(2) {
                    let (at, millis) = (draw.within(0..2_000), draw.within(300..8_000));
                    holds.push(Hold {
                        role,
                        gate: Gate::Forward,
                        at,
                        millis,
                    });
                }
                if draw.chance(3) {
                    let (at, millis) = (draw.within(0..4_000), draw.within(200..3_000));
                    holds.push(Hold {
                        role,
                        gate: Gate::CloseWindow,
                        at,
                        millis,
                    });
                }
            }
        }
        Change::Leave { evict } => {
            if evict || draw.chance(2) {
                let drain = if evict { 20_000..30_000 } else { 500..10_000 };
                let millis = draw.within(drain);
                holds.push(Hold {
                    role: Role::Leaver,
                    gate: Gate::DrainSend,
                    at: 0,
                    millis,
                });
            }
            if draw.chance(2) {
                let (at, millis) = (draw.within(0..500), draw.within(500..8_000));
                holds.push(Hold {
                    role: Role::Leaver,
                    gate: Gate::Leave,
                    at,
                    millis,
                });
            }
            if draw.chance(2) {
                let (at, millis) = (draw.within(0..1_500), draw.within(300..8_000));
                holds.push(Hold {
                    role: Role::Leaver,
                    gate: Gate::Forward,
                    at,
                    millis,
                });
            }
            for survivor in 0..2 {
                if draw.chance(3) {
                    let (at, millis) = (draw.within(0..4_000), draw.within(1_000..10_000));
                    holds.push(Hold {
                        role: Role::Survivor(survivor),
                        gate: Gate::Pass,
                        at,
                        millis,
                    });
                }
            }
        }
    }
    // After an eviction (15 s of silence) the drain may still be held, so
    // writes then go on long enough to reach it.
    let spread = if change == (Change::Leave { evict: true }) {
        50..9_000
    } else {
        50..3_000
    };
    let writes = (0..2 + draw.next(5))
        .map(|index| Write {
            delay: if index == 0 {
                draw.within(0..1_500)
            } else {
                draw.within(spread.clone())
            },
            kind: if draw.chance(3) {
                Kind::Delete
            } else {
                Kind::Set
            },
            new_list: draw.chance(2),
        })
        .collect();
    Schedule {
        change,
        prefix: format!("r{seed}k"),
        holds,
        writes,
    }
}

/// A client write by `to`, recorded as `Cluster::write` records it, except
/// that a node may answer `W` (a leaver that has left, a displaced source
/// that confirmed the join; the model's `Refuses`): the write is not sent
/// again (`W_RETRY = FALSE`). With `leaving`, the leaver of a decommission
/// (not evicted) may end its process while the write is on its way: a
/// connection it refuses once discovery has published the leave leaves no
/// reply, its leg changing nothing, as the model's refused leg changes
/// nothing.
async fn send(c: &mut Cluster, kind: Kind, value: &str, to: &[String], leaving: bool) {
    c.events.step(Step::Write {
        delete: kind == Kind::Delete,
        value: value.to_string(),
        to: to.to_vec(),
    });
    for node in to {
        let port = c.port(node);
        // A write a fence holds is answered once the fence is down or its
        // hold runs out: the clock has to move while it waits.
        let (key, value_owned) = (c.key.clone(), value.to_string());
        let request = tokio::spawn(async move {
            let frame = match kind {
                Kind::Set => format!("S {} {}\n{key}{value_owned}", key.len(), value_owned.len()),
                Kind::Delete => format!("D {}\n{key}", key.len()),
            };
            let mut client = Client::new();
            for _ in 0..2 {
                match client.attempt(port, frame.as_bytes()).await {
                    Reply::Line(line, _) => return Ok(line),
                    Reply::NotSent(error) => return Err(error),
                    Reply::Lost => {}
                }
            }
            panic!("no reply from {port} on a fresh connection either");
        });
        while !request.is_finished() {
            run_for(Duration::from_millis(50)).await;
        }
        let line = match request.await.unwrap() {
            Ok(line) => line,
            Err(_)
                if leaving
                    && node == LEAVER
                    && !roster(c.dport).await.iter().any(|(name, _)| name == LEAVER) =>
            {
                continue;
            }
            Err(error) => panic!("{kind:?} {value} on {node}: {error}"),
        };
        assert!(
            matches!(line.as_str(), "S" | "D" | "N" | "W"),
            "{kind:?} {value} on {node}: {line:?}"
        );
        c.events.step(Step::Reply {
            node: node.clone(),
            line,
        });
    }
}

async fn run(schedule: &Schedule) -> CopyRun {
    let names: &[&'static str] = match schedule.change {
        Change::Join => &WITH_JOINER,
        Change::Leave { .. } => &MEMBERS,
    };
    let mut c = Cluster::new(names, &schedule.prefix, |owners| match schedule.change {
        Change::Join => owners.contains(&JOINER.to_string()),
        Change::Leave { .. } => owners.contains(&LEAVER.to_string()),
    })
    .await;
    let (before, after) = match schedule.change {
        Change::Join => (owners_in(&MEMBERS, &c.key), owners_in(&WITH_JOINER, &c.key)),
        Change::Leave { .. } => (
            owners_in(&MEMBERS, &c.key),
            owners_in(&MEMBERS[1..], &c.key),
        ),
    };
    for name in MEMBERS {
        c.start(name);
        run_for(Duration::from_secs(25)).await;
    }
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &before).await;
    run_for(Duration::from_secs(70)).await;
    if schedule.change == (Change::Leave { evict: true }) {
        // As in `decommission(true)`: half a second into the leaver's
        // heartbeat period, so the hold does not race a heartbeat in flight.
        let phase = c.node(LEAVER).started;
        while (tokio::time::Instant::now() - phase).as_millis() % 5000 != 500 {
            run_for(Duration::from_millis(250)).await;
        }
    }
    c.events.step(Step::Start);
    let started = tokio::time::Instant::now();
    let survivors: Vec<&str> = MEMBERS[1..].to_vec();
    let mut holders = Vec::new();
    for hold in schedule.holds.clone() {
        let node = match hold.role {
            Role::Leaver => LEAVER,
            Role::Source(rank) => before[rank].as_str(),
            Role::Survivor(index) => survivors[index],
        };
        let gates = Arc::clone(&c.node(node).gates);
        if hold.at == 0 {
            // Held before the change starts, not after a task switch.
            hold.gate.of(&gates).hold();
        }
        holders.push(tokio::spawn(async move {
            if hold.at > 0 {
                tokio::time::sleep(Duration::from_millis(hold.at)).await;
                hold.gate.of(&gates).hold();
            }
            tokio::time::sleep(Duration::from_millis(hold.millis)).await;
            hold.gate.of(&gates).release();
        }));
    }
    match schedule.change {
        Change::Join => c.start(JOINER),
        Change::Leave { evict } => {
            if evict {
                c.node(LEAVER).gates.heartbeat.hold();
            }
            c.node(LEAVER).leave.notify_one();
        }
    }
    for (index, write) in schedule.writes.iter().enumerate() {
        run_for(Duration::from_millis(write.delay)).await;
        // A leaver whose process has ended refuses the connection, which the
        // model leaves out. An evicted leaver's copy is out of the model's
        // reach once discovery has evicted it (it does not refuse), and the
        // leaver stops on its own after 15 s without an acknowledged
        // heartbeat, possibly before discovery publishes the eviction: it
        // is written by the old list only well before that.
        let (by_old, leaving) = match schedule.change {
            Change::Join => (true, false),
            Change::Leave { evict: false } => (!c.node(LEAVER).handle.is_finished(), true),
            Change::Leave { evict: true } => (started.elapsed() < Duration::from_secs(10), false),
        };
        if !by_old {
            run_until_members_below(c.dport, 3).await;
        }
        let listed = roster(c.dport).await;
        let published = match schedule.change {
            Change::Join => listed.iter().any(|(name, _)| name == JOINER),
            Change::Leave { .. } => !listed.iter().any(|(name, _)| name == LEAVER),
        };
        let by_new = published && (write.new_list || !by_old);
        let to = if by_new { &after } else { &before };
        send(&mut c, write.kind, &format!("v{}", index + 2), to, leaving).await;
    }
    while !holders.iter().all(JoinHandle::is_finished) {
        run_for(Duration::from_millis(250)).await;
    }
    match schedule.change {
        Change::Join => {
            run_until_members(c.dport, 4).await;
            run_for(Duration::from_secs(40)).await;
            join_run(c.stop(), &MEMBERS, JOINER, &[])
        }
        Change::Leave { .. } => {
            run_until_members_below(c.dport, 3).await;
            run_for(Duration::from_secs(40)).await;
            leave_run(c.stop(), &MEMBERS, LEAVER)
        }
    }
}

/// What a run went through, to show which orderings the seeds reach.
#[derive(Debug, Default, Clone, Copy)]
struct Reached {
    joins: usize,
    leaves: usize,
    writes: usize,
    before_publish: usize,
    after_publish_by_old: usize,
    after_publish_by_new: usize,
    refused: usize,
    evicted: usize,
    fence_gave_up: usize,
}

impl Reached {
    fn of(run: &CopyRun) -> Reached {
        let events = &run.recording.events;
        let joining = run.script == "join";
        let mut reached = Reached {
            joins: usize::from(joining),
            leaves: usize::from(!joining),
            ..Reached::default()
        };
        let mut published = false;
        let start = events
            .iter()
            .rposition(|e| *e == Event::Harness(Step::Start))
            .expect("no Step::Start in the trace");
        for event in &events[start + 1..] {
            match event {
                Event::Discovery(discovery::Observed::Published { cause, members }) => {
                    let done = if joining {
                        members.iter().any(|m| m == JOINER)
                    } else {
                        !members.iter().any(|m| m == LEAVER)
                    };
                    if done && !published {
                        published = true;
                        reached.evicted += usize::from(*cause == "evicted");
                    }
                }
                Event::Harness(Step::Write { to, .. }) => {
                    reached.writes += 1;
                    reached.before_publish += usize::from(!published);
                    if published {
                        let by_new = if joining {
                            to.iter().any(|n| n == JOINER)
                        } else {
                            !to.iter().any(|n| n == LEAVER)
                        };
                        if by_new {
                            reached.after_publish_by_new += 1;
                        } else {
                            reached.after_publish_by_old += 1;
                        }
                    }
                }
                Event::Harness(Step::Reply { line, .. }) if line == "W" => reached.refused += 1,
                Event::Node(
                    _,
                    Observed::LeaveFence("gave_up") | Observed::JoinFence("gave_up"),
                ) => {
                    reached.fence_gave_up += 1;
                }
                _ => {}
            }
        }
        reached
    }

    fn add(&mut self, other: Reached) {
        self.joins += other.joins;
        self.leaves += other.leaves;
        self.writes += other.writes;
        self.before_publish += other.before_publish;
        self.after_publish_by_old += other.after_publish_by_old;
        self.after_publish_by_new += other.after_publish_by_new;
        self.refused += other.refused;
        self.evicted += other.evicted;
        self.fence_gave_up += other.fence_gave_up;
    }
}

fn trace_of(seed: u64) -> (TlaTrace, Reached) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let _spin = spin();
        let run = run(&schedule(seed)).await;
        (copy_trace(&run), Reached::of(&run))
    })
}

fn check(seeds: std::ops::Range<u64>) {
    let mut diverged = Vec::new();
    let mut total = Reached::default();
    for seed in seeds {
        let (trace, reached) = trace_of(seed);
        total.add(reached);
        match tlc_explains(&format!("random-{seed}"), &trace) {
            Ok(()) => eprintln!("seed {seed}: explained, {reached:?}"),
            Err(at) => {
                eprintln!(
                    "seed {seed}: {:?}\nno behaviour of CopyLifecycle.tla explains event {at}: {}\n{}",
                    schedule(seed),
                    record_line(&trace, at),
                    trace.module
                );
                diverged.push(seed);
            }
        }
    }
    eprintln!("reached in all: {total:?}");
    assert!(
        diverged.is_empty(),
        "seeds whose trace CopyLifecycle.tla does not explain: {diverged:?}; replay one with \
         SIM_TRACE_SEED=<seed> SIM_TRACES=1 cargo test --bin nanocached-node -- \
         sim::trace::random::changes_from_the_environment --ignored --nocapture"
    );
}

#[test]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
fn random_changes_conform_to_the_copy_lifecycle_model() {
    check(1..17);
}

#[test]
#[ignore]
fn changes_from_the_environment() {
    let number = |name: &str| -> u64 {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} is not set"))
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    };
    let first = number("SIM_TRACE_SEED");
    check(first..first + number("SIM_TRACES"));
}
