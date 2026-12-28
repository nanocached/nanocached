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

// Membership changes: runs checked against `Membership.tla`.

/// One membership change of a generated run, `after` ms past the previous
/// one (or the start).
#[derive(Debug, Clone, Copy)]
enum Membership {
    /// The next node of `JOINERS` starts and joins.
    Join,
    /// A member's process ends.
    Kill(usize),
    /// A member's heartbeats stop reaching discovery for `millis` ms; past
    /// 15 s discovery evicts it, and once heard again it starts over.
    Silence { member: usize, millis: u64 },
    /// An owner of the key's process ends and, `gap` ms later, a member that
    /// is no owner goes silent for `millis` ms, while the surviving owner's
    /// re-replication pass is held for `held` ms from the start.
    TwoLossesInOnePass {
        owner: usize,
        other: usize,
        gap: u64,
        millis: u64,
        held: u64,
    },
}

#[derive(Debug, Clone, Copy)]
struct Step2 {
    after: u64,
    change: Membership,
}

#[derive(Debug, Clone)]
struct MembershipSchedule {
    prefix: String,
    /// A change may start before the previous one has played out
    /// (`Membership.tla`'s `overlapped`).
    overlap: bool,
    steps: Vec<Step2>,
    /// Gates held on members, by index into the names, `at` ms past the
    /// start. A forward gate is let go once discovery promotes a joiner:
    /// `Membership.tla` leaves out the joiner's fence, which gives up on a
    /// forward held past its 2 s (`copy_accepted_fence_gives_up`).
    holds: Vec<(usize, Gate, u64, u64)>,
    /// Writes, `delay` ms apart; `fresh` refreshes the client's list from
    /// discovery first, otherwise it keeps the list it last wrote by.
    writes: Vec<(u64, Kind, bool)>,
}

const ALL: [&str; 5] = ["node-a", "node-b", "node-c", "node-d", "node-e"];
const FIRST: usize = 3;

fn membership_schedule(seed: u64) -> MembershipSchedule {
    let mut draw = Draw(seed ^ 0x6d65_6d62_6572_7321);
    let mut joins = 0;
    let mut kills = 0;
    let mut steps: Vec<Step2> = (0..2 + draw.next(3))
        .map(|_| {
            let after = draw.within(3_000..40_000);
            let change = match draw.next(6) {
                0 | 1 if joins < ALL.len() - FIRST => {
                    joins += 1;
                    Membership::Join
                }
                2 if kills == 0 => {
                    kills += 1;
                    Membership::Kill(draw.next(ALL.len() as u64) as usize)
                }
                _ => Membership::Silence {
                    member: draw.next(ALL.len() as u64) as usize,
                    millis: if draw.chance(2) {
                        draw.within(16_000..30_000)
                    } else {
                        draw.within(2_000..10_000)
                    },
                },
            };
            Step2 { after, change }
        })
        .collect();
    let holds = (0..draw.next(4))
        .map(|_| {
            let gate = match draw.next(4) {
                0 => Gate::Transfer,
                1 => Gate::Forward,
                2 => Gate::CloseWindow,
                _ => Gate::Pass,
            };
            let node = draw.next(ALL.len() as u64) as usize;
            (node, gate, draw.within(0..60_000), draw.within(500..20_000))
        })
        .collect();
    let writes = (0..3 + draw.next(6))
        .map(|_| {
            (
                draw.within(500..12_000),
                if draw.chance(3) {
                    Kind::Delete
                } else {
                    Kind::Set
                },
                !draw.chance(3),
            )
        })
        .collect();
    if draw.chance(3) {
        if joins < ALL.len() - FIRST {
            steps.push(Step2 {
                after: draw.within(3_000..10_000),
                change: Membership::Join,
            });
        }
        let gap = draw.within(0..20_000);
        steps.push(Step2 {
            after: draw.within(3_000..10_000),
            change: Membership::TwoLossesInOnePass {
                owner: draw.next(REPLICATION as u64) as usize,
                other: draw.next(ALL.len() as u64) as usize,
                gap,
                millis: draw.within(16_000..60_000),
                held: gap + draw.within(20_000..50_000),
            },
        });
    }
    MembershipSchedule {
        prefix: format!("m{seed}k"),
        overlap: seed.is_multiple_of(2),
        steps,
        holds,
        writes,
    }
}

/// A client write as `Membership.tla` has it: to the key's owners by the
/// client's list; a `W` makes it take the published list and send the
/// write to the owners on it it has not sent to yet. A leg to a node in
/// `dead` that the connection refuses gets no reply, as a leg to a dead
/// node has none in the model: the published list still names a killed
/// node until discovery evicts it.
async fn send_by_list(
    c: &mut Cluster,
    kind: Kind,
    value: &str,
    list: &mut Vec<String>,
    dead: &[&str],
) {
    let names: Vec<&str> = list.iter().map(String::as_str).collect();
    let mut legs = owners_in(&names, &c.key);
    c.events.step(Step::Write {
        delete: kind == Kind::Delete,
        value: value.to_string(),
        to: legs.clone(),
    });
    let mut sent = legs.clone();
    while let Some(node) = legs.pop() {
        let port = c.port(&node);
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
            Err(_) if dead.contains(&node.as_str()) => continue,
            Err(error) => panic!("{kind:?} {value} on {node}: {error}"),
        };
        assert!(
            matches!(line.as_str(), "S" | "D" | "N" | "W"),
            "{kind:?} {value} on {node}: {line:?}"
        );
        let refused = line == "W";
        c.events.step(Step::Reply {
            node: node.clone(),
            line,
        });
        if refused {
            *list = roster(c.dport).await.into_iter().map(|(n, _)| n).collect();
            let names: Vec<&str> = list.iter().map(String::as_str).collect();
            for owner in owners_in(&names, &c.key) {
                if !sent.contains(&owner) {
                    sent.push(owner.clone());
                    legs.push(owner);
                }
            }
        }
    }
}

fn promotions(events: &Events) -> usize {
    let promoted = |event: &&Event| {
        matches!(
            event,
            Event::Discovery(discovery::Observed::Published {
                cause: "promoted",
                ..
            })
        )
    };
    events.0.lock().unwrap().iter().filter(promoted).count()
}

async fn next_promotion(events: &Events) {
    let before = promotions(events);
    while promotions(events) == before {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn run_membership(schedule: &MembershipSchedule) -> Recording {
    let mut c = Cluster::new(&ALL, &schedule.prefix, |_| true).await;
    for name in &ALL[..FIRST] {
        c.start(name);
        run_for(Duration::from_secs(25)).await;
    }
    run_until_members(c.dport, FIRST).await;
    let first = owners_in(&ALL[..FIRST], &c.key);
    c.set_untraced("v1", &first).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    let mut holders = Vec::new();
    // Held on nodes that are running at the start; a joiner's gates are
    // its own once it starts.
    for &(node, gate, at, millis) in &schedule.holds {
        let Some(node) = c.nodes[node].as_ref() else {
            continue;
        };
        let gates = Arc::clone(&node.gates);
        let events = c.events.clone();
        holders.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(at)).await;
            gate.of(&gates).hold();
            let span = tokio::time::sleep(Duration::from_millis(millis));
            if gate == Gate::Forward {
                tokio::select! {
                    () = span => {}
                    () = next_promotion(&events) => {}
                }
            } else {
                span.await;
            }
            gate.of(&gates).release();
        }));
    }
    // The membership changes run beside the client, one at a time as
    // `Membership.tla` has them: a join, a kill or a silence long enough
    // to evict starts only once the previous one has played out (the
    // published members are the running ones, unchanged for 10 s). A
    // short silence, which evicts nobody, can come at any time, and only
    // to a member.
    let mut next_joiner = FIRST;
    let mut dead: Vec<&'static str> = Vec::new();
    let mut steps = schedule.steps.iter().peekable();
    let mut writes = schedule.writes.iter().peekable();
    let mut step_at = tokio::time::Instant::now();
    let mut write_at = tokio::time::Instant::now();
    let mut silences: Vec<(&'static str, tokio::time::Instant)> = Vec::new();
    let mut next_silence: Option<(&'static str, tokio::time::Instant, Duration)> = None;
    let mut list: Vec<String> = ALL[..FIRST].iter().map(|n| n.to_string()).collect();
    let mut value = 1;
    let mut settled_since: Option<tokio::time::Instant> = None;
    loop {
        let now = tokio::time::Instant::now();
        let silent = silences.len();
        silences.retain(|(name, until)| {
            if now >= *until {
                c.hear(name);
                false
            } else {
                true
            }
        });
        let heartbeats_let_through = silences.len() < silent;
        if heartbeats_let_through {
            settle().await;
        }
        if let Some((name, _, millis)) = next_silence.take_if(|(_, at, _)| now >= *at) {
            c.silence(name);
            silences.push((name, now + millis));
        }
        if let Some(step) = steps.peek()
            && now >= step_at + Duration::from_millis(step.after)
        {
            let running: Vec<&'static str> = ALL[..next_joiner]
                .iter()
                .copied()
                .filter(|n| !dead.contains(n))
                .collect();
            let mut listed: Vec<String> =
                roster(c.dport).await.into_iter().map(|(n, _)| n).collect();
            listed.sort();
            let all_listed = silences.is_empty()
                && next_silence.is_none()
                && listed
                    .iter()
                    .map(String::as_str)
                    .eq(running.iter().copied());
            settled_since = match (all_listed, settled_since) {
                (false, _) => None,
                (true, None) => Some(now),
                (true, since) => since,
            };
            let short =
                matches!(step.change, Membership::Silence { millis, .. } if millis < 15_000);
            let settled = settled_since.is_some_and(|since| now >= since + Duration::from_secs(10));
            let members: Vec<&'static str> = running
                .iter()
                .copied()
                .filter(|n| listed.iter().any(|l| l == n))
                .filter(|n| !silences.iter().any(|(s, _)| s == n))
                .collect();
            let alone = matches!(step.change, Membership::TwoLossesInOnePass { .. });
            if (settled || !alone && (short || schedule.overlap)) && !members.is_empty() {
                match step.change {
                    Membership::Join if next_joiner < ALL.len() => {
                        c.start(ALL[next_joiner]);
                        next_joiner += 1;
                    }
                    Membership::Kill(index) if members.len() > 2 => {
                        let name = members[index % members.len()];
                        c.kill(name);
                        dead.push(name);
                    }
                    Membership::Silence { member, millis } => {
                        let name = members[member % members.len()];
                        c.silence(name);
                        silences.push((name, now + Duration::from_millis(millis)));
                    }
                    Membership::TwoLossesInOnePass {
                        owner,
                        other,
                        gap,
                        millis,
                        held,
                    } if members.len() > REPLICATION + 1 => {
                        let owners = owners_in(&members, &c.key);
                        let (owned, rest): (Vec<&'static str>, Vec<&'static str>) = members
                            .iter()
                            .partition(|n| owners.contains(&n.to_string()));
                        let lost = owned[owner];
                        for survivor in owned.iter().filter(|n| **n != lost) {
                            let gates = Arc::clone(&c.node(survivor).gates);
                            gates.pass.hold();
                            holders.push(tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_millis(held)).await;
                                gates.pass.release();
                            }));
                        }
                        c.kill(lost);
                        dead.push(lost);
                        next_silence = Some((
                            rest[other % rest.len()],
                            now + Duration::from_millis(gap),
                            Duration::from_millis(millis),
                        ));
                    }
                    _ => {}
                }
                steps.next();
                step_at = now;
                settled_since = None;
            }
        }
        if let Some(&&(delay, kind, fresh)) = writes.peek()
            && now >= write_at + Duration::from_millis(delay)
        {
            write_at = now;
            writes.next();
            if fresh {
                list = roster(c.dport).await.into_iter().map(|(n, _)| n).collect();
            }
            let names: Vec<&str> = list.iter().map(String::as_str).collect();
            // The model's client writes only when every owner on its list
            // is running, and has none to write to once every member was
            // evicted.
            let owners = owners_in(&names, &c.key);
            if !owners.is_empty() && owners.iter().all(|n| !dead.contains(&n.as_str())) {
                value += 1;
                send_by_list(&mut c, kind, &format!("v{value}"), &mut list, &dead).await;
            }
        }
        if steps.peek().is_none()
            && writes.peek().is_none()
            && silences.is_empty()
            && next_silence.is_none()
        {
            break;
        }
        assert!(
            now - step_at < Duration::from_secs(600),
            "the cluster never settled for the next change"
        );
        run_for(Duration::from_millis(250)).await;
    }
    while !holders.iter().all(JoinHandle::is_finished) {
        run_for(Duration::from_millis(250)).await;
    }
    let expected = next_joiner - dead.len();
    let mut waited = Duration::ZERO;
    while roster(c.dport).await.len() != expected {
        assert!(
            waited < Duration::from_secs(300),
            "discovery never listed {expected} members"
        );
        run_for(Duration::from_millis(500)).await;
        waited += Duration::from_millis(500);
    }
    run_for(Duration::from_secs(60)).await;
    c.stop()
}

fn membership_trace(seed: u64) -> TlaTrace {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let _spin = spin();
        tla_trace(&run_membership(&membership_schedule(seed)).await)
    })
}

fn check_membership(seeds: impl IntoIterator<Item = u64>) {
    let mut diverged = Vec::new();
    let mut total = std::collections::BTreeMap::<String, usize>::new();
    for seed in seeds {
        let trace = membership_trace(seed);
        for line in trace.module.lines() {
            if let Some(ev) = line.trim().strip_prefix("[ev |-> \"") {
                let ev = ev.split('"').next().unwrap_or_default();
                let ev = if ev == "reply" && line.contains("ok |-> FALSE") {
                    "refused"
                } else {
                    ev
                };
                *total.entry(ev.to_string()).or_default() += 1;
            }
        }
        let started = std::time::Instant::now();
        match tlc_explains(&format!("random-membership-{seed}"), &trace) {
            Ok(()) => eprintln!("seed {seed}: explained (TLC {:?})", started.elapsed()),
            Err(at) => {
                eprintln!(
                    "seed {seed}: {:?}\nno behaviour of Membership.tla explains event {at}: {}\n{}",
                    membership_schedule(seed),
                    record_line(&trace, at),
                    trace.module
                );
                diverged.push(seed);
            }
        }
    }
    eprintln!("events in all: {total:?}");
    assert!(
        diverged.is_empty(),
        "seeds whose trace Membership.tla does not explain: {diverged:?}; replay one with \
         SIM_TRACE_SEED=<seed> SIM_TRACES=1 cargo test --bin nanocached-node -- \
         sim::trace::random::memberships_from_the_environment --ignored --nocapture"
    );
}

#[test]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
fn random_memberships_conform_to_the_membership_model() {
    check_membership(1..17);
}

#[test]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
fn memberships_the_nightly_left_unexplained_conform_to_the_membership_model() {
    check_membership([
        52_171_413_260_001_678,
        51_851_779_204_001_080,
        51_851_779_204_001_282,
    ]);
}

#[test]
#[ignore]
fn memberships_from_the_environment() {
    let number = |name: &str| -> u64 {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} is not set"))
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    };
    let first = number("SIM_TRACE_SEED");
    check_membership(first..first + number("SIM_TRACES"));
}
