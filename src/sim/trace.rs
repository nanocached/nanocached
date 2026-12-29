use super::*;
use crate::hash_ring::HashRing;
use crate::key::Key;

mod random;

const REPLICATION: usize = 2;

struct Recording {
    events: Vec<Event>,
    key: String,
    names: Vec<&'static str>,
    address: std::collections::HashMap<String, String>,
}

struct TlaTrace {
    spec: &'static str,
    module: String,
    config: String,
}

fn model_names(nodes: &[&str], key: &str) -> std::collections::HashMap<String, String> {
    HashRing::new(nodes.iter().map(|n| n.to_string()).collect())
        .owners(
            &Key::unnamespaced(Bytes::from(key.to_string())),
            nodes.len(),
        )
        .into_iter()
        .zip(["a", "b", "c", "d", "e", "f"])
        .map(|(node, name)| (node.to_string(), name.to_string()))
        .collect()
}

fn tla_set<'a>(names: impl IntoIterator<Item = &'a String>) -> String {
    let mut names: Vec<&String> = names.into_iter().collect();
    names.sort();
    let quoted: Vec<String> = names.iter().map(|n| format!("{n:?}")).collect();
    format!("{{{}}}", quoted.join(", "))
}

fn tla_value(value: Option<&[u8]>) -> u32 {
    value.map_or(0, |value| {
        std::str::from_utf8(value)
            .ok()
            .and_then(|v| v.strip_prefix('v'))
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("not a traced value: {value:?}"))
    })
}

fn tla_trace(recording: &Recording) -> TlaTrace {
    let Recording {
        events,
        key,
        names: nodes,
        address,
    } = recording;
    let model = model_names(nodes, key);
    let by_address: std::collections::HashMap<&String, &String> = address
        .iter()
        .map(|(node, addr)| (addr, &model[node]))
        .collect();
    let names = |list: &[String]| tla_set(list.iter().map(|n| &model[n]));
    let addressed = |list: &[String]| tla_set(list.iter().map(|a| by_address[a]));
    let start = events
        .iter()
        .rposition(|e| *e == Event::Harness(Step::Start))
        .expect("no Step::Start in the trace");
    let members0: Vec<String> = events[..start]
        .iter()
        .rev()
        .find_map(|e| match e {
            Event::Discovery(discovery::Observed::Published { members, .. }) => {
                Some(members.clone())
            }
            _ => None,
        })
        .expect("nothing published before the start");
    let mut records = Vec::new();
    let mut writes = 0;
    for event in &events[start + 1..] {
        let record = match event {
            Event::Node(node, Observed::Copy { value, marked, .. }) => format!(
                "[ev |-> \"copy\", node |-> {:?}, val |-> {}, marked |-> {}]",
                model[node],
                tla_value(value.as_deref()),
                if *marked { "TRUE" } else { "FALSE" }
            ),
            Event::Node(
                node,
                Observed::View {
                    cause: "adopted",
                    members,
                },
            ) => format!(
                "[ev |-> \"adopted\", node |-> {:?}, members |-> {}]",
                model[node],
                names(members)
            ),
            Event::Node(
                _,
                Observed::View { .. }
                | Observed::WindowClosed { .. }
                | Observed::Lingering { .. }
                | Observed::RollbackStarted
                | Observed::SlotDropped
                | Observed::JoinFence(_)
                | Observed::LeaveFence(_),
            ) => continue,
            Event::Node(
                node,
                Observed::Routed {
                    forwards, mirrors, ..
                },
            ) => format!(
                "[ev |-> \"routed\", node |-> {:?}, forwards |-> {}, mirrors |-> {}]",
                model[node],
                addressed(forwards),
                addressed(mirrors)
            ),
            Event::Node(node, Observed::GotList { members }) => format!(
                "[ev |-> \"got\", node |-> {:?}, members |-> {}]",
                model[node],
                names(members)
            ),
            Event::Node(node, Observed::ConfirmedByFence) => {
                format!("[ev |-> \"confirmed\", node |-> {:?}]", model[node])
            }
            Event::Node(node, Observed::Rejoined) => {
                format!("[ev |-> \"rejoined\", node |-> {:?}]", model[node])
            }
            Event::Node(node, Observed::PassParked { before }) => format!(
                "[ev |-> \"parked\", node |-> {:?}, members |-> {}]",
                model[node],
                names(before)
            ),
            Event::Node(node, Observed::RosterFetched) => {
                format!("[ev |-> \"fetched\", node |-> {:?}]", model[node])
            }
            Event::Node(node, Observed::PassOpened { before, after }) => format!(
                "[ev |-> \"opened\", node |-> {:?}, before |-> {}, after |-> {}]",
                model[node],
                names(before),
                names(after)
            ),
            Event::Discovery(discovery::Observed::Published { members, .. }) => {
                format!("[ev |-> \"published\", members |-> {}]", names(members))
            }
            Event::Discovery(discovery::Observed::JoinStarted { joiner }) => {
                format!("[ev |-> \"started\", node |-> {:?}]", model[joiner])
            }
            Event::Discovery(discovery::Observed::JoinAbandoned { joiner }) => {
                format!("[ev |-> \"abandoned\", node |-> {:?}]", model[joiner])
            }
            Event::Discovery(discovery::Observed::CancelAcknowledged { joiner, source }) => {
                format!(
                    "[ev |-> \"cancelled\", node |-> {:?}, joiner |-> {:?}]",
                    model[source], model[joiner]
                )
            }
            Event::Harness(Step::Start) => unreachable!(),
            Event::Harness(Step::Write { delete, value, to }) => {
                writes += 1;
                let val = tla_value(Some(value.as_bytes()));
                assert_eq!(val, writes + 1, "values must be v2, v3, … in write order");
                format!(
                    "[ev |-> \"write\", kind |-> {:?}, val |-> {val}, to |-> {}]",
                    if *delete { "del" } else { "set" },
                    names(to)
                )
            }
            Event::Harness(Step::Reply { node, line }) => format!(
                "[ev |-> \"reply\", node |-> {:?}, ok |-> {}]",
                model[node],
                if line == "W" { "FALSE" } else { "TRUE" }
            ),
            Event::Harness(Step::Clear { .. }) => panic!("Membership.tla has no clears"),
            Event::Harness(Step::Kill(node)) => {
                format!("[ev |-> \"kill\", node |-> {:?}]", model[node])
            }
            Event::Harness(Step::Silence(node)) => {
                format!("[ev |-> \"silence\", node |-> {:?}]", model[node])
            }
            Event::Harness(Step::Heard(node)) => {
                format!("[ev |-> \"heard\", node |-> {:?}]", model[node])
            }
            Event::Harness(Step::End) => "[ev |-> \"end\"]".to_string(),
        };
        records.push(record);
    }
    assert_eq!(
        events.last(),
        Some(&Event::Harness(Step::End)),
        "the trace does not end with Step::End"
    );
    let joiners: Vec<&String> = nodes
        .iter()
        .filter(|n| !members0.iter().any(|m| m == *n))
        .map(|n| &model[*n])
        .collect();
    let module = format!(
        "---- MODULE Recorded ----\nEXTENDS MembershipTrace\nRecorded == <<\n  {}\n>>\n====\n",
        records.join(",\n  ")
    );
    let config = format!(
        "CONSTANTS\n  Members0 = {}\n  Joiners = {}\n  R = {REPLICATION}\n  MaxOps = {writes}\n  \
         MaxChanges = 100\n  CLEAR_ON_REJOIN = TRUE\n  PASS_STOPS_ON_SILENCE = TRUE\n  STEPWISE = TRUE\n  \
         REREGISTER = TRUE\n  FLIP_PASS = TRUE\n  Trace <- Recorded\nINIT TraceInit\nNEXT TraceNext\nCONSTRAINT Furthest\n\
         INVARIANT Unfinished\n",
        names(&members0),
        tla_set(joiners)
    );
    TlaTrace {
        spec: "Membership",
        module,
        config,
    }
}

struct CopyRun {
    recording: Recording,
    settled: bool,
    script: &'static str,
    sources: Vec<String>,
    displaced: Vec<String>,
    empty: Vec<String>,
    target: String,
}

fn copy_trace(run: &CopyRun) -> TlaTrace {
    let CopyRun {
        recording: Recording { events, .. },
        settled,
        script,
        sources,
        displaced,
        empty,
        target,
    } = run;
    let mut rolling_back = false;
    let mut slots: Vec<&String> = sources.iter().collect();
    let in_model = |node: &String| sources.contains(node) || node == target;
    let start = events
        .iter()
        .rposition(|e| *e == Event::Harness(Step::Start))
        .expect("no Step::Start in the trace");
    let mut records = Vec::new();
    let mut ops = 0;
    let mut kinds = std::collections::BTreeSet::<String>::new();
    let mut start_op = |kind: &'static str, val: Option<u32>, to: &[String]| {
        ops += 1;
        let val = val.unwrap_or(ops + 1);
        assert_eq!(val, ops + 1, "values must be v2, v3, … in op order");
        kinds.insert(kind.to_string());
        format!(
            "[ev |-> \"write\", kind |-> {kind:?}, val |-> {val}, to |-> {}]",
            tla_set(to)
        )
    };
    for event in &events[start + 1..] {
        let record = match event {
            Event::Node(node, Observed::Copy { value, marked, .. }) => {
                assert!(in_model(node), "{node} is not in the model: {event:?}");
                format!(
                    "[ev |-> \"copy\", node |-> {node:?}, val |-> {}, marked |-> {}]",
                    tla_value(value.as_deref()),
                    if *marked { "TRUE" } else { "FALSE" }
                )
            }
            Event::Node(node, Observed::WindowClosed { joiner })
                if sources.contains(node) && joiner == target =>
            {
                format!("[ev |-> \"closed\", node |-> {node:?}]")
            }
            Event::Node(node, Observed::Lingering { joiner })
                if sources.contains(node) && joiner == target =>
            {
                format!("[ev |-> \"lingering\", node |-> {node:?}]")
            }
            Event::Node(node, Observed::JoinFence(state))
                if *script == "join" && node == target =>
            {
                format!("[ev |-> \"fence\", state |-> {state:?}]")
            }
            Event::Node(node, Observed::LeaveFence(state))
                if *script == "leave" && displaced.contains(node) =>
            {
                format!("[ev |-> \"fence\", state |-> {state:?}]")
            }
            Event::Node(node, Observed::RollbackStarted)
                if sources.contains(node) && !rolling_back =>
            {
                rolling_back = true;
                "[ev |-> \"abandon\"]".to_string()
            }
            Event::Node(node, Observed::SlotDropped) if sources.contains(node) => {
                slots.retain(|n| *n != node);
                if !slots.is_empty() {
                    continue;
                }
                "[ev |-> \"dropped\"]".to_string()
            }
            Event::Node(node, Observed::Rejoined) if in_model(node) => {
                panic!("CopyLifecycle.tla has one change; {node} joined again: {event:?}")
            }
            Event::Node(
                _,
                Observed::View { .. }
                | Observed::Routed { .. }
                | Observed::GotList { .. }
                | Observed::Rejoined
                | Observed::PassParked { .. }
                | Observed::RosterFetched
                | Observed::PassOpened { .. }
                | Observed::ConfirmedByFence
                | Observed::WindowClosed { .. }
                | Observed::Lingering { .. }
                | Observed::RollbackStarted
                | Observed::SlotDropped
                | Observed::JoinFence(_)
                | Observed::LeaveFence(_),
            ) => continue,
            Event::Discovery(discovery::Observed::Published { cause, members }) => format!(
                "[ev |-> \"published\", cause |-> {cause:?}, members |-> {}]",
                tla_set(members)
            ),
            Event::Discovery(
                discovery::Observed::JoinStarted { .. }
                | discovery::Observed::JoinAbandoned { .. }
                | discovery::Observed::CancelAcknowledged { .. },
            ) => continue,
            Event::Harness(Step::Start) => unreachable!(),
            Event::Harness(Step::Write { delete, value, to }) => start_op(
                if *delete { "del" } else { "set" },
                Some(tla_value(Some(value.as_bytes()))),
                to,
            ),
            Event::Harness(Step::Clear { to }) => start_op("clear", None, to),
            Event::Harness(Step::Reply { node, .. }) => {
                format!("[ev |-> \"reply\", node |-> {node:?}]")
            }
            Event::Harness(Step::Kill(_) | Step::Silence(_) | Step::Heard(_)) => {
                panic!("CopyLifecycle.tla has no kills or silences: {event:?}")
            }
            Event::Harness(Step::End) => format!(
                "[ev |-> \"end\", settled |-> {}]",
                if *settled { "TRUE" } else { "FALSE" }
            ),
        };
        records.push(record);
    }
    assert_eq!(
        events.last(),
        Some(&Event::Harness(Step::End)),
        "the trace does not end with Step::End"
    );
    let module = format!(
        "---- MODULE Recorded ----\nEXTENDS CopyLifecycleTrace\nRecorded == <<\n  {}\n>>\n====\n",
        records.join(",\n  ")
    );
    let config = format!(
        "CONSTANTS\n  SCRIPT = {script:?}\n  Sources = {}\n  Displaced = {}\n  T = {target:?}\n  \
         MaxOps = {ops}\n  Kinds = {}\n  Empty = {}\n  TOMB_DELETE = TRUE\n  TOMB_EXPIRY = TRUE\n  \
         HOLD_MARKS = TRUE\n  CLEAR_FORWARD = TRUE\n  K_LINGERING = TRUE\n  DRAIN_STOPS = TRUE\n  \
         MARK_ATOMIC = TRUE\n  POST_CONFIRM_WRITES = TRUE\n  W_RETRY = FALSE\n  SECOND_JOIN = TRUE\n  \
         EVICT = TRUE\n  INFLIGHT = TRUE\n  Trace <- Recorded\nINIT TraceInit\nNEXT TraceNext\nCONSTRAINT Furthest\n\
         INVARIANT Unfinished\n",
        tla_set(sources),
        tla_set(displaced),
        tla_set(&kinds),
        tla_set(empty),
    );
    TlaTrace {
        spec: "CopyLifecycle",
        module,
        config,
    }
}

fn tlc_explains(name: &str, trace: &TlaTrace) -> Result<(), usize> {
    let jar = std::env::var("TLA2TOOLS")
        .expect("TLA2TOOLS must name tla2tools.jar (v1.7.4) to check traces");
    let dir = std::env::temp_dir().join(format!("tla-trace-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("Recorded.tla"), &trace.module).unwrap();
    std::fs::write(dir.join("Recorded.cfg"), &trace.config).unwrap();
    let spec = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("spec/tla");
    let output = std::process::Command::new("java")
        .arg(format!("-DTLA-Library={}", spec.display()))
        .arg(format!("-Djava.io.tmpdir={}", dir.display()))
        .args(["-XX:+UseParallelGC", "-cp", &jar, "tlc2.TLC", "-deadlock"])
        .args(["-workers", "1", "-metadir"])
        .arg(dir.join("meta"))
        .args(["-config", "Recorded.cfg", "Recorded.tla"])
        .current_dir(&dir)
        .output()
        .expect("run java");
    let out = String::from_utf8_lossy(&output.stdout);
    if out.contains("Invariant Unfinished is violated") {
        std::fs::remove_dir_all(&dir).unwrap();
        Ok(())
    } else if out.contains("Model checking completed. No error has been found.") {
        eprintln!("trace and TLC files kept in {}", dir.display());
        let explained = out
            .lines()
            .filter_map(|line| line.strip_prefix("<<\"explained up to\", "))
            .filter_map(|rest| rest.trim_end_matches(">>").parse::<usize>().ok())
            .max()
            .unwrap_or(0);
        Err(explained + 1)
    } else {
        panic!(
            "TLC gave no verdict on {}:\n{out}\n{}",
            dir.display(),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn record_line(trace: &TlaTrace, at: usize) -> &str {
    trace
        .module
        .lines()
        .skip_while(|line| !line.starts_with("Recorded =="))
        .nth(at)
        .unwrap_or("(past the end)")
}

fn assert_explained(name: &str, trace: &TlaTrace) {
    if let Err(at) = tlc_explains(name, trace) {
        panic!(
            "no behaviour of {}.tla explains event {at} of the trace: {}\n{}",
            trace.spec,
            record_line(trace, at),
            trace.module
        );
    }
}

struct Cluster {
    events: Events,
    key: String,
    names: Vec<&'static str>,
    ports: Vec<Port>,
    nodes: Vec<Option<Node>>,
    client: Client,
    dport: u16,
    disc: JoinHandle<()>,
}

impl Cluster {
    async fn new(
        names: &[&'static str],
        prefix: &str,
        pick: impl Fn(&[String]) -> bool,
    ) -> Cluster {
        let key = (0..)
            .map(|i| format!("{prefix}{i}"))
            .find(|key| pick(&owners_in(names, key)))
            .unwrap();
        let events = Events::default();
        let mut dp = Port::reserve();
        let dport = dp.number;
        let disc = start_discovery_with(
            &mut dp,
            Duration::from_secs(15),
            Duration::from_secs(15),
            events.discovery(),
        );
        settle().await;
        Cluster {
            events,
            key,
            names: names.to_vec(),
            ports: names.iter().map(|_| Port::reserve()).collect(),
            nodes: names.iter().map(|_| None).collect(),
            client: Client::new(),
            dport,
            disc,
        }
    }

    fn index(&self, name: &str) -> usize {
        self.names.iter().position(|n| *n == name).unwrap()
    }

    fn port(&self, name: &str) -> u16 {
        self.ports[self.index(name)].number
    }

    fn node(&self, name: &str) -> &Node {
        self.nodes[self.index(name)].as_ref().unwrap()
    }

    fn start(&mut self, name: &'static str) {
        let i = self.index(name);
        let observer = self.events.node(name, &[&self.key]);
        self.nodes[i] = Some(start_node_gated(
            &mut self.ports[i],
            &[self.dport],
            Some(name),
            Arc::new(SimGates::default()),
            observer,
        ));
    }

    async fn set_untraced(&mut self, value: &str, to: &[impl AsRef<str>]) {
        for node in to {
            let port = self.port(node.as_ref());
            assert_eq!(self.client.set(port, &self.key, value).await, "S");
        }
    }

    async fn write(&mut self, delete: bool, value: &str, to: &[impl AsRef<str>]) {
        let to: Vec<String> = to.iter().map(|n| n.as_ref().to_string()).collect();
        self.events.step(Step::Write {
            delete,
            value: value.to_string(),
            to: to.clone(),
        });
        for node in &to {
            let port = self.port(node);
            let line = if delete {
                self.client.delete(port, &self.key).await
            } else {
                self.client.set(port, &self.key, value).await
            };
            self.events.step(Step::Reply {
                node: node.clone(),
                line: line.clone(),
            });
            assert_ne!(line, "W", "{value} on {node}");
        }
    }

    async fn clear(&mut self, to: &[impl AsRef<str>]) {
        let to: Vec<String> = to.iter().map(|n| n.as_ref().to_string()).collect();
        self.events.step(Step::Clear { to: to.clone() });
        for node in &to {
            let port = self.port(node);
            let line = self.client.clear(port, "").await;
            self.events.step(Step::Reply {
                node: node.clone(),
                line: line.clone(),
            });
            assert_ne!(line, "W", "clear on {node}");
        }
    }

    fn kill(&mut self, name: &str) {
        self.events.step(Step::Kill(name.to_string()));
        self.node(name).abort();
    }

    fn silence(&self, name: &str) {
        self.events.step(Step::Silence(name.to_string()));
        self.node(name).gates.heartbeat.hold();
    }

    fn hear(&self, name: &str) {
        self.events.step(Step::Heard(name.to_string()));
        self.node(name).gates.heartbeat.release();
    }

    fn stop(self) -> Recording {
        self.events.step(Step::End);
        self.disc.abort();
        for node in self.nodes.iter().flatten() {
            node.abort();
        }
        Recording {
            events: self.events.take(),
            address: self
                .names
                .iter()
                .zip(&self.ports)
                .map(|(name, port)| (name.to_string(), format!("127.0.0.1:{}", port.number)))
                .collect(),
            key: self.key,
            names: self.names,
        }
    }
}

async fn abandoned_join() -> Recording {
    let mut c = Cluster::new(&["node-a", "node-b", "node-j"], "q", |owners| {
        owners.contains(&"node-j".to_string())
    })
    .await;
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 2).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(30)).await;
    c.events.step(Step::Start);
    c.node("node-b").gates.transfer.hold();
    c.start("node-j");
    run_for(Duration::from_secs(62)).await;
    c.node("node-b").gates.transfer.release();
    run_for(Duration::from_millis(1500)).await;
    c.write(false, "v2", &["node-a", "node-b"]).await;
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

async fn join_with_held_forwards() -> Cluster {
    let mut c = Cluster::new(&["node-a", "node-b", "node-j"], "h", |owners| {
        owners.contains(&"node-j".to_string())
    })
    .await;
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 2).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(30)).await;
    c.events.step(Step::Start);
    c.node("node-b").gates.transfer.hold();
    for source in ["node-a", "node-b"] {
        c.node(source).gates.forward.hold();
    }
    c.start("node-j");
    run_until_recorded(&c, |e| {
        matches!(
            e,
            Event::Node(node, Observed::Copy { .. }) if node == "node-j"
        )
    })
    .await;
    for value in ["v2", "v3", "v4"] {
        c.write(false, value, &["node-a", "node-b"]).await;
        run_for(Duration::from_millis(500)).await;
    }
    c
}

async fn replaced_forward() -> Recording {
    let c = join_with_held_forwards().await;
    for source in ["node-a", "node-b"] {
        c.node(source).gates.forward.release();
    }
    run_for(Duration::from_secs(2)).await;
    c.node("node-b").gates.transfer.release();
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

async fn lost_forwards() -> Recording {
    let c = join_with_held_forwards().await;
    run_for(Duration::from_secs(50)).await;
    run_until_recorded(&c, |e| {
        matches!(
            e,
            Event::Discovery(discovery::Observed::JoinAbandoned { .. })
        )
    })
    .await;
    run_for(Duration::from_secs(1)).await;
    for source in ["node-a", "node-b"] {
        c.node(source).gates.forward.release();
    }
    c.node("node-b").gates.transfer.release();
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

async fn join_with_a_late_source() -> Cluster {
    let names = ["node-a", "node-b", "node-j"];
    let mut c = Cluster::new(&names, "l", |after| !after.contains(&"node-b".to_string())).await;
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 2).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.silence("node-a");
    c.silence("node-b");
    run_until_members(c.dport, 0).await;
    c.hear("node-a");
    run_until_members(c.dport, 1).await;
    c.node("node-a").gates.transfer.hold();
    c.start("node-j");
    run_until_recorded(&c, |e| {
        matches!(e, Event::Discovery(discovery::Observed::JoinStarted { joiner }) if joiner == "node-j")
    })
    .await;
    c.hear("node-b");
    run_until_recorded(
        &c,
        |e| matches!(e, Event::Node(node, Observed::Copy { marked: true, .. }) if node == "node-b"),
    )
    .await;
    c
}

async fn late_source_promoted() -> Recording {
    let mut c = join_with_a_late_source().await;
    c.write(false, "v2", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(1)).await;
    c.node("node-a").gates.transfer.release();
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

async fn late_source_of_an_abandoned_join() -> Recording {
    let c = join_with_a_late_source().await;
    run_for(Duration::from_secs(50)).await;
    run_until_recorded(&c, |e| {
        matches!(e, Event::Discovery(discovery::Observed::CancelAcknowledged { source, .. }) if source == "node-b")
    })
    .await;
    c.node("node-a").gates.transfer.release();
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

async fn superseded_generation() -> Recording {
    let mut c = Cluster::new(&["node-a", "node-b", "node-c", "node-j"], "g", |_| true).await;
    c.key = (0..)
        .map(|i| format!("g{i}"))
        .find(|key| {
            let mut after = owners_in(&["node-a", "node-b", "node-j"], key);
            after.sort();
            after == ["node-b", "node-j"]
                && owners_in(&["node-a", "node-b", "node-c"], key).contains(&"node-a".to_string())
        })
        .unwrap();
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    c.start("node-c");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.node("node-a")
        .gates
        .unanswered_migrates
        .store(2, Ordering::SeqCst);
    c.node("node-a").gates.close_window.hold();
    c.silence("node-c");
    let first_migrate = tokio::time::Instant::now();
    c.start("node-j");
    run_until_members(c.dport, 2).await;
    c.silence("node-a");
    c.node("node-j").gates.drop_join.notify_one();
    run_until_members(c.dport, 3).await;
    assert_eq!(
        c.node("node-a")
            .gates
            .unanswered_migrates
            .load(Ordering::SeqCst),
        0,
        "the first generation's retried M had not reached node-a when node-j was promoted"
    );
    assert!(
        first_migrate.elapsed() < 2 * discovery::OUTBOUND_IO_TIMEOUT,
        "node-j was promoted after the first generation's second M timed out: {:?}",
        first_migrate.elapsed()
    );
    run_for(Duration::from_secs(5)).await;
    c.hear("node-a");
    run_for(Duration::from_secs(2)).await;
    c.node("node-a").gates.close_window.release();
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_join_superseded_by_its_next_generation_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = superseded_generation().await;
    drop(spin);
    assert_explained("superseded-generation", &tla_trace(&recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_member_registered_during_a_join_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = late_source_promoted().await;
    drop(spin);
    assert_explained("late-source", &tla_trace(&recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_member_registered_during_an_abandoned_join_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = late_source_of_an_abandoned_join().await;
    drop(spin);
    assert_explained("late-source-abandoned", &tla_trace(&recording));
}

async fn join_into_an_emptied_cluster() -> Recording {
    let mut c = Cluster::new(&["node-a", "node-b", "node-j"], "e", |_| true).await;
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 2).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.silence("node-a");
    c.silence("node-b");
    run_until_members(c.dport, 0).await;
    c.start("node-j");
    run_until_members(c.dport, 1).await;
    run_for(Duration::from_secs(10)).await;
    c.hear("node-a");
    c.hear("node-b");
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_join_into_an_emptied_cluster_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = join_into_an_emptied_cluster().await;
    drop(spin);
    assert_explained("join-into-emptied", &tla_trace(&recording));
}

async fn return_after_the_witness_is_gone() -> Recording {
    let mut c = Cluster::new(&["node-a", "node-b", "node-c"], "w", |_| true).await;
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 2).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.silence("node-a");
    run_until_members(c.dport, 1).await;
    run_for(Duration::from_secs(70)).await;
    c.start("node-c");
    run_until_listed(&c, 2).await;
    run_for(Duration::from_secs(70)).await;
    c.write(false, "v2", &["node-b", "node-c"]).await;
    c.kill("node-b");
    run_until_members(c.dport, 1).await;
    run_for(Duration::from_secs(70)).await;
    c.hear("node-a");
    run_until_listed(&c, 2).await;
    run_for(Duration::from_secs(70)).await;
    c.stop()
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_return_after_the_witness_is_gone_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = return_after_the_witness_is_gone().await;
    drop(spin);
    assert_explained("witness-gone", &tla_trace(&recording));
}

async fn pass_after_eviction() -> Recording {
    let mut c = Cluster::new(&["node-a", "node-b", "node-c"], "p", |owners| {
        owners.contains(&"node-a".to_string()) && owners.contains(&"node-c".to_string())
    })
    .await;
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    c.start("node-c");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &["node-a", "node-c"]).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.node("node-a").gates.pass.hold();
    c.kill("node-c");
    run_until_members(c.dport, 2).await;
    run_for(Duration::from_secs(6)).await;
    c.silence("node-a");
    run_until_members(c.dport, 1).await;
    run_for(Duration::from_secs(5)).await;
    c.write(true, "v2", &["node-b"]).await;
    run_for(Duration::from_secs(1)).await;
    c.node("node-a").gates.pass.release();
    run_for(Duration::from_secs(2)).await;
    c.hear("node-a");
    run_until_members(c.dport, 2).await;
    run_for(Duration::from_secs(30)).await;
    c.stop()
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn an_abandoned_join_and_the_next_attempt_conform_to_the_membership_model() {
    let spin = spin();
    let recording = abandoned_join().await;
    drop(spin);
    assert_explained("abandoned-join", &tla_trace(&recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_forward_replaced_by_a_newer_one_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = replaced_forward().await;
    drop(spin);
    assert_explained("replaced-forward", &tla_trace(&recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_forward_lost_to_an_abandoned_join_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = lost_forwards().await;
    drop(spin);
    assert_explained("lost-forwards", &tla_trace(&recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_pass_held_across_its_nodes_eviction_conforms_to_the_membership_model() {
    let spin = spin();
    let recording = pass_after_eviction().await;
    drop(spin);
    assert_explained("pass-after-eviction", &tla_trace(&recording));
}

async fn held_pass_across_an_abandoned_join() -> (Recording, Option<String>) {
    let names = ["node-a", "node-b", "node-c", "node-j"];
    let mut c = Cluster::new(&names, "o", |owners| owners == ["node-a", "node-j"]).await;
    c.key = (0..)
        .map(|i| format!("o{i}"))
        .find(|key| {
            owners_in(&names[..3], key) == ["node-a", "node-b"]
                && owners_in(&names, key) == ["node-a", "node-j"]
        })
        .unwrap();
    for name in &names[..3] {
        c.start(name);
        run_for(Duration::from_secs(25)).await;
    }
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &["node-a", "node-b"]).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.node("node-a").gates.pass.hold();
    c.kill("node-b");
    run_until_members(c.dport, 2).await;
    run_for(Duration::from_secs(6)).await;
    c.write(false, "v2", &["node-a", "node-c"]).await;
    c.start("node-j");
    run_until_recorded(&c, |e| {
        matches!(
            e,
            Event::Node(node, Observed::Copy { marked: true, .. }) if node == "node-c"
        )
    })
    .await;
    c.node("node-a").gates.pass.release();
    c.kill("node-j");
    run_until_recorded(&c, |e| {
        matches!(
            e,
            Event::Discovery(discovery::Observed::JoinAbandoned { .. })
        )
    })
    .await;
    run_for(Duration::from_secs(30)).await;
    let port = c.port("node-c");
    let value = c.client.value(port, &c.key).await;
    (c.stop(), value)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_pass_held_across_a_write_and_an_abandoned_join_conforms_to_the_membership_model() {
    let spin = spin();
    let (recording, _) = held_pass_across_an_abandoned_join().await;
    drop(spin);
    assert_explained("held-pass-abandoned-join", &tla_trace(&recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_abandoned_join_leaves_the_last_write_despite_a_pass_that_read_before_it() {
    let _spin = spin();
    let (_, value) = held_pass_across_an_abandoned_join().await;
    assert_eq!(value.as_deref(), Some("v2"));
}

struct JoinAndEviction {
    recording: Recording,
    displaced: String,
    silenced: String,
    promoted: String,
}

async fn join_and_eviction() -> JoinAndEviction {
    let names = ["node-a", "node-b", "node-c", "node-d"];
    let mut c = Cluster::new(&names, "k", |after| after.contains(&"node-d".to_string())).await;
    let before = owners_in(&names[..3], &c.key);
    let after = owners_in(&names, &c.key);
    let displaced = before.iter().find(|n| !after.contains(n)).unwrap().clone();
    let silenced = after.iter().find(|n| *n != "node-d").unwrap().clone();
    let survivors: Vec<&str> = names.into_iter().filter(|n| *n != silenced).collect();
    let promoted = owners_in(&survivors, &c.key)
        .into_iter()
        .find(|n| !after.contains(n))
        .unwrap();

    for (i, name) in names.into_iter().enumerate() {
        if name == "node-d" {
            c.node(&displaced).gates.transfer.hold();
        }
        c.start(name);
        run_for(Duration::from_secs(25)).await;
        if name == "node-d" {
            c.write(false, "v2", &before).await;
            c.node(&displaced).gates.transfer.release();
        }
        run_until_members(c.dport, i + 1).await;
        if name == "node-d" {
            run_for(Duration::from_secs(10)).await;
            c.write(false, "v3", &after).await;
        }
        if i == 2 {
            c.set_untraced("v1", &before).await;
            run_for(Duration::from_secs(70)).await;
            c.events.step(Step::Start);
        }
    }
    run_for(Duration::from_secs(70)).await;
    c.silence(&silenced);
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(10)).await;
    c.write(false, "v4", &["node-d", promoted.as_str()]).await;
    run_for(Duration::from_secs(70)).await;
    c.hear(&silenced);
    run_until_members(c.dport, 4).await;
    run_for(Duration::from_secs(30)).await;
    JoinAndEviction {
        recording: c.stop(),
        displaced,
        silenced,
        promoted,
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_join_an_eviction_and_a_return_conform_to_the_membership_model() {
    let spin = spin();
    let run = join_and_eviction().await;
    drop(spin);
    assert_explained("join-and-eviction", &tla_trace(&run.recording));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn nodes_and_discovery_record_a_join_and_an_eviction_in_order() {
    let _spin = spin();
    let JoinAndEviction {
        recording:
            Recording {
                events,
                key,
                address,
                ..
            },
        displaced,
        silenced,
        promoted,
    } = join_and_eviction().await;
    let key = Bytes::from(key);
    let copy = |node: &str, cause: &str, value: Option<&str>, marked: bool| {
        let (node, cause, key) = (node.to_string(), cause.to_string(), key.clone());
        let value = value.map(|v| Bytes::from(v.to_string()));
        move |event: &Event| {
            *event
                == Event::Node(
                    node.clone(),
                    Observed::Copy {
                        key: key.clone(),
                        cause: cause.clone(),
                        value: value.clone(),
                        marked,
                    },
                )
        }
    };
    let published = |cause: &'static str, without: Option<&str>| {
        let members: Vec<String> = ["node-a", "node-b", "node-c", "node-d"]
            .into_iter()
            .filter(|n| Some(*n) != without)
            .map(str::to_string)
            .collect();
        move |event: &Event| {
            *event
                == Event::Discovery(discovery::Observed::Published {
                    cause,
                    members: members.clone(),
                })
        }
    };
    let routed = |node: Option<&str>, forwards: Vec<&str>, mirrors: Vec<&str>| {
        let node = node.map(str::to_string);
        let forwards: Vec<String> = forwards.iter().map(|n| address[*n].clone()).collect();
        let mirrors: Vec<String> = mirrors.iter().map(|n| address[*n].clone()).collect();
        let key = key.clone();
        move |event: &Event| {
            matches!(event, Event::Node(at, Observed::Routed { key: k, forwards: f, mirrors: m })
                if node.as_ref().is_none_or(|node| node == at)
                    && *k == key && *f == forwards && *m == mirrors)
        }
    };
    type Expected<'a> = (&'a str, Box<dyn Fn(&Event) -> bool + 'a>);
    let expected: Vec<Expected> = vec![
        (
            "join started",
            Box::new(|e: &Event| {
                *e == Event::Discovery(discovery::Observed::JoinStarted {
                    joiner: "node-d".to_string(),
                })
            }),
        ),
        (
            "transfer",
            Box::new(copy("node-d", "HandoffSet", Some("v1"), false)),
        ),
        (
            "write forwarded to the joiner",
            Box::new(routed(None, vec!["node-d"], vec![])),
        ),
        (
            "forwarded copy",
            Box::new(copy("node-d", "HandoffSet", Some("v2"), false)),
        ),
        (
            "source marked",
            Box::new(copy(&displaced, "MarkMigrated", Some("v2"), true)),
        ),
        ("promoted", Box::new(published("promoted", None))),
        ("swept", Box::new(copy(&displaced, "Sweep", None, false))),
        ("evicted", Box::new(published("evicted", Some(&silenced)))),
        (
            "pass",
            Box::new(copy(&promoted, "HandoffSet", Some("v3"), false)),
        ),
        (
            "write mirrored",
            Box::new(routed(Some("node-d"), vec![], vec![&promoted])),
        ),
        (
            "written to the promoted owner",
            Box::new(copy(&promoted, "Set", Some("v4"), false)),
        ),
        (
            "rejoined",
            Box::new(|e: &Event| *e == Event::Node(silenced.clone(), Observed::Rejoined)),
        ),
        (
            "cleared",
            Box::new(copy(&silenced, "ClearAll", None, false)),
        ),
    ];
    let mut rest = events.iter();
    for (what, matches) in &expected {
        assert!(
            rest.any(matches),
            "{what}: missing or out of order in {events:#?}"
        );
    }
    for (at, event) in events.iter().enumerate() {
        if let Event::Node(
            _,
            Observed::View {
                cause: "adopted",
                members,
            },
        ) = event
        {
            assert!(
                events[..at].iter().any(|e| matches!(
                    e,
                    Event::Discovery(discovery::Observed::Published { members: m, .. }) if m == members
                )),
                "{event:?} before discovery published it: {events:#?}"
            );
        }
    }
}

fn owners_in(members: &[&str], key: &str) -> Vec<String> {
    HashRing::new(members.iter().map(|n| n.to_string()).collect())
        .owners(
            &Key::unnamespaced(Bytes::from(key.to_string())),
            REPLICATION,
        )
        .into_iter()
        .map(str::to_string)
        .collect()
}

fn join_run(recording: Recording, before: &[&str], joiner: &str, empty: &[&str]) -> CopyRun {
    let after: Vec<&str> = before.iter().copied().chain([joiner]).collect();
    let (old, new) = (
        owners_in(before, &recording.key),
        owners_in(&after, &recording.key),
    );
    let sources: Vec<String> = old
        .into_iter()
        .filter(|n| !empty.contains(&n.as_str()))
        .chain(empty.iter().map(|n| n.to_string()))
        .collect();
    CopyRun {
        displaced: sources
            .iter()
            .filter(|n| !new.contains(n))
            .cloned()
            .collect(),
        sources,
        empty: empty.iter().map(|n| n.to_string()).collect(),
        target: joiner.to_string(),
        script: "join",
        settled: true,
        recording,
    }
}

fn leave_run(recording: Recording, before: &[&str], leaver: &str) -> CopyRun {
    let after: Vec<&str> = before.iter().copied().filter(|n| *n != leaver).collect();
    let (old, new) = (
        owners_in(before, &recording.key),
        owners_in(&after, &recording.key),
    );
    CopyRun {
        target: new.iter().find(|n| !old.contains(n)).unwrap().clone(),
        displaced: vec![leaver.to_string()],
        sources: old,
        empty: Vec::new(),
        script: "leave",
        settled: true,
        recording,
    }
}

async fn run_until_listed(c: &Cluster, members: usize) {
    for _ in 0..600 {
        if roster(c.dport).await.len() >= members {
            return;
        }
        run_for(Duration::from_millis(100)).await;
    }
    panic!("discovery never listed {members} members");
}

async fn run_until_recorded(c: &Cluster, what: impl Fn(&Event) -> bool) {
    for _ in 0..200 {
        if c.events.0.lock().unwrap().iter().any(&what) {
            return;
        }
        run_for(Duration::from_millis(100)).await;
    }
    panic!("the awaited event was never recorded");
}

async fn clear_during_transfer() -> CopyRun {
    let names = ["node-a", "node-b", "node-c"];
    let mut c = Cluster::new(&names, "jc", |after| after.contains(&"node-c".to_string())).await;
    let before = owners_in(&names[..2], &c.key);
    c.start("node-a");
    run_for(Duration::from_secs(20)).await;
    c.start("node-b");
    run_for(Duration::from_secs(25)).await;
    run_until_members(c.dport, 2).await;
    c.set_untraced("v1", &before).await;
    for i in 0..20 {
        let port = c.port("node-a");
        assert_eq!(c.client.set(port, &format!("filler{i}"), "f").await, "S");
    }
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    for source in &before {
        c.node(source).gates.transfer.hold();
        c.node(source).gates.forward.hold();
    }
    c.start("node-c");
    run_for(Duration::from_secs(5)).await;
    c.write(false, "v2", &before).await;
    c.clear(&before).await;
    for source in &before {
        c.node(source).gates.transfer.release();
    }
    run_for(FORWARD_LAG).await;
    for source in &before {
        c.node(source).gates.forward.release();
    }
    run_until_members(c.dport, 3).await;
    run_for(Duration::from_secs(30)).await;
    join_run(c.stop(), &names[..2], "node-c", &[])
}

async fn lingering_joiner() -> CopyRun {
    let names = ["node-a", "node-b", "node-c", "node-d", "node-e"];
    let mut c = Cluster::new(&names, "lk", |after| {
        after.contains(&"node-d".to_string()) && !after.contains(&"node-e".to_string())
    })
    .await;
    let before = owners_in(&names[..3], &c.key);
    let after = owners_in(&names[..4], &c.key);
    let held = before.iter().find(|n| after.contains(n)).unwrap().clone();
    for name in &names[..3] {
        c.start(name);
        run_for(Duration::from_secs(25)).await;
    }
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &before).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.node(&held).gates.transfer.hold();
    c.node(&held).gates.forward.hold();
    c.node(&held).gates.close_window.hold();
    c.start("node-d");
    run_for(Duration::from_secs(25)).await;
    c.write(false, "v2", &before).await;
    c.start("node-e");
    c.node(&held).gates.transfer.release();
    run_until_listed(&c, 4).await;
    run_for(Duration::from_millis(300)).await;
    c.node(&held).gates.close_window.release();
    run_for(Duration::from_secs(3)).await;
    c.write(false, "v3", &after).await;
    c.node(&held).gates.forward.release();
    run_for(Duration::from_secs(40)).await;
    join_run(c.stop(), &names[..3], "node-d", &[])
}

async fn decommission(evicted: bool) -> CopyRun {
    let names = ["node-a", "node-b", "node-c"];
    let mut c = Cluster::new(&names, "dl", |owners| {
        owners.contains(&"node-a".to_string())
    })
    .await;
    let before = owners_in(&names, &c.key);
    let after = owners_in(&names[1..], &c.key);
    for name in names {
        c.start(name);
        run_for(Duration::from_secs(25)).await;
    }
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &before).await;
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.node("node-a").gates.drain_send.hold();
    if evicted {
        let phase = c.node("node-a").started;
        while (tokio::time::Instant::now() - phase).as_millis() % 5000 != 500 {
            run_for(Duration::from_millis(250)).await;
        }
        c.node("node-a").gates.heartbeat.hold();
    }
    c.node("node-a").leave.notify_one();
    run_for(Duration::from_secs(1)).await;
    if evicted {
        run_until_members_below(c.dport, 3).await;
        run_for(Duration::from_secs(2)).await;
        c.write(false, "v2", &after).await;
        c.node("node-a").gates.drain_send.release();
    } else {
        c.write(false, "v2", &before).await;
        c.node("node-a").gates.drain_send.release();
        run_until_members_below(c.dport, 3).await;
        run_for(Duration::from_secs(2)).await;
        c.write(false, "v3", &after).await;
    }
    run_for(Duration::from_secs(40)).await;
    leave_run(c.stop(), &names, "node-a")
}

async fn arrival_during_rollback() -> CopyRun {
    let names = ["node-a", "node-b", "node-x", "node-j"];
    let mut c = Cluster::new(&names, "ra", |after| {
        after.contains(&"node-a".to_string()) && after.contains(&"node-j".to_string())
    })
    .await;
    assert_eq!(owners_in(&names[..3], &c.key), ["node-a", "node-x"]);
    let fillers: Vec<String> = (0..)
        .map(|i| format!("rf{i}"))
        .filter(|k| {
            owners_in(&names[..3], k).contains(&"node-b".to_string())
                && owners_in(&names, k).contains(&"node-j".to_string())
        })
        .take(5)
        .collect();
    for name in &names[..3] {
        c.start(name);
        run_for(Duration::from_secs(25)).await;
    }
    run_until_members(c.dport, 3).await;
    c.set_untraced("v1", &["node-a", "node-x"]).await;
    for key in &fillers {
        let port = c.port("node-b");
        assert_eq!(c.client.set(port, key, "f").await, "S");
    }
    run_for(Duration::from_secs(70)).await;
    c.events.step(Step::Start);
    c.node("node-x").gates.transfer.hold();
    c.node("node-b").gates.transfer.hold();
    c.node("node-b").gates.rollback.hold();
    c.node("node-a").gates.pass.hold();
    c.start("node-j");
    run_for(Duration::from_secs(3)).await;
    c.node("node-x").gates.heartbeat.hold();
    run_until_members_below(c.dport, 3).await;
    c.node("node-b").gates.transfer.release();
    run_until_recorded(&c, |e| {
        *e == Event::Node("node-b".to_string(), Observed::RollbackStarted)
    })
    .await;
    run_for(Duration::from_secs(1)).await;
    c.node("node-a").gates.pass.release();
    run_until_recorded(
        &c,
        |e| matches!(e, Event::Node(node, Observed::Copy { .. }) if node == "node-b"),
    )
    .await;
    run_for(Duration::from_millis(100)).await;
    CopyRun {
        settled: false,
        ..join_run(c.stop(), &names[..3], "node-j", &["node-b"])
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_clear_during_a_transfer_conforms_to_the_copy_lifecycle_model() {
    let spin = spin();
    let run = clear_during_transfer().await;
    drop(spin);
    assert_explained("clear-during-transfer", &copy_trace(&run));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_joiner_made_lingering_before_its_fence_closed_conforms_to_the_copy_lifecycle_model() {
    let spin = spin();
    let run = lingering_joiner().await;
    drop(spin);
    assert_explained("lingering-joiner", &copy_trace(&run));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_decommission_conforms_to_the_copy_lifecycle_model() {
    let spin = spin();
    let run = decommission(false).await;
    drop(spin);
    assert_explained("decommission", &copy_trace(&run));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_decommission_whose_leaver_is_evicted_mid_drain_conforms_to_the_copy_lifecycle_model() {
    let spin = spin();
    let run = decommission(true).await;
    drop(spin);
    assert_explained("evicted-drain", &copy_trace(&run));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
#[ignore = "needs TLA2TOOLS; run by the tla-traces CI job"]
async fn a_copy_arriving_during_a_rollback_conforms_to_the_copy_lifecycle_model() {
    let spin = spin();
    let run = arrival_during_rollback().await;
    drop(spin);
    assert_explained("arrival-during-rollback", &copy_trace(&run));
}
