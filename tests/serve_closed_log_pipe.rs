#![cfg(unix)]

use std::io::{BufRead, BufReader, PipeReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const NODE: &str = env!("CARGO_BIN_EXE_nanocached-node");
const DISCOVERY: &str = env!("CARGO_BIN_EXE_nanocached-discovery");
const PROXY: &str = env!("CARGO_BIN_EXE_nanocached-proxy");
const DISCOVERY_STARTUP_GRACE: Duration = Duration::from_secs(15);

const GET: &[u8] = b"G 4\nname";
const MISS: &[u8] = b"N\n";
const LIST: &[u8] = b"L\n";
const BUSY: &[u8] = b"B\n";
const NOT_A_REQUEST: &[u8] = b"\n";

const NODE_DROPPED_LOG_LINES: &str = "nanocached_node_log_lines_dropped_total";
const DISCOVERY_DROPPED_LOG_LINES: &str = "nanocached_discovery_log_lines_dropped_total";
const PROXY_DROPPED_LOG_LINES: &str = "nanocached_proxy_log_lines_dropped_total";

struct Server {
    child: Child,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start(binary: &str, extra: &[&str], stdout: Stdio, stderr: Stdio) -> Server {
    let port = free_port();
    let child = Command::new(binary)
        .args(["--host", "127.0.0.1", "--port", &port.to_string()])
        .args(extra)
        .env_remove("NANOCACHED_AUTH_SECRET")
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .spawn()
        .expect("the binary starts");
    Server { child, port }
}

fn start_with_one_pipe_for_stdout_and_stderr(binary: &str) -> (Server, PipeReader) {
    let (reader, writer) = std::io::pipe().unwrap();
    let server = start(
        binary,
        &[],
        writer.try_clone().unwrap().into(),
        writer.into(),
    );
    (server, reader)
}

fn start_with_stdout_closed(binary: &str, extra: &[&str]) -> Server {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    start(binary, extra, writer.into(), Stdio::null())
}

fn answer(port: u16, request: &[u8]) -> Option<Vec<u8>> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(request).ok()?;
    let mut reply = [0u8; 2];
    stream.read_exact(&mut reply).ok()?;
    Some(reply.to_vec())
}

fn wait_until_it_answers(server: &Server, request: &[u8], expected: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match answer(server.port, request) {
            Some(reply) => {
                assert_eq!(reply, expected, "unexpected reply to the readiness request");
                return;
            }
            None => {
                assert!(
                    Instant::now() < deadline,
                    "the server did not start serving"
                );
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn assert_it_goes_on_answering(server: &mut Server, request: &[u8], expected: &[u8]) {
    for _ in 0..3 {
        assert_eq!(
            answer(server.port, request).as_deref(),
            Some(expected),
            "a server that lost its log reader must answer as before"
        );
    }
    assert_eq!(
        server.child.try_wait().unwrap(),
        None,
        "a server that lost its log reader must keep running"
    );
}

fn assert_it_survives_the_line_about_the_refusal(server: &mut Server) {
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        assert_eq!(
            server.child.try_wait().unwrap(),
            None,
            "a server that lost its log reader must keep running"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn start_with_metrics(binary: &str, extra: &[&str], stdout: Stdio, stderr: Stdio) -> (Server, u16) {
    let metrics_port = free_port();
    let mut args = vec!["--metrics-port".to_string(), metrics_port.to_string()];
    args.extend(extra.iter().map(|arg| arg.to_string()));
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    (start(binary, &args, stdout, stderr), metrics_port)
}

fn start_with_metrics_and_one_log_pipe(binary: &str, extra: &[&str]) -> (Server, u16, PipeReader) {
    let (reader, writer) = std::io::pipe().unwrap();
    let (server, metrics_port) = start_with_metrics(
        binary,
        extra,
        writer.try_clone().unwrap().into(),
        writer.into(),
    );
    (server, metrics_port, reader)
}

fn scraped_value(metrics_port: u16, metric: &str) -> Option<u64> {
    let mut stream = TcpStream::connect(("127.0.0.1", metrics_port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    response
        .lines()
        .find_map(|line| line.strip_prefix(metric)?.strip_prefix(' ')?.parse().ok())
}

fn wait_until_it_reports(metrics_port: u16, metric: &str, reported: impl Fn(u64) -> bool) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let value = scraped_value(metrics_port, metric);
        if let Some(value) = value.filter(|value| reported(*value)) {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "{metric} stayed at {value:?} on the metrics endpoint"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn shows_within(
    stdout: impl Read + Send + 'static,
    marker: &'static str,
    within: Duration,
) -> bool {
    let (shown_tx, shown_rx) = mpsc::channel();
    thread::spawn(move || {
        let shown = BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
            .any(|line| line.contains(marker));
        if shown {
            let _ = shown_tx.send(());
        }
    });
    shown_rx.recv_timeout(within).is_ok()
}

#[test]
fn a_node_whose_stdout_was_closed_answers_its_clients() {
    let mut node = start(NODE, &[], Stdio::piped(), Stdio::null());
    wait_until_it_answers(&node, GET, MISS);
    drop(node.child.stdout.take().unwrap());

    assert_it_goes_on_answering(&mut node, GET, MISS);
}

#[test]
fn a_discovery_whose_stdout_was_closed_admits_a_node() {
    let mut discovery = start(DISCOVERY, &[], Stdio::piped(), Stdio::null());
    wait_until_it_answers(&discovery, LIST, BUSY);
    drop(discovery.child.stdout.take().unwrap());

    let discovery_addr = format!("127.0.0.1:{}", discovery.port);
    let mut node = start(
        NODE,
        &["--discovery", &discovery_addr],
        Stdio::piped(),
        Stdio::null(),
    );

    assert!(
        shows_within(
            node.child.stdout.take().unwrap(),
            "INFO joined the cluster via discovery at ",
            DISCOVERY_STARTUP_GRACE + Duration::from_secs(30),
        ),
        "the node never joined the cluster"
    );
}

#[test]
fn a_node_whose_stdout_and_stderr_were_closed_answers_after_a_request_it_refused() {
    let (mut node, log_reader) = start_with_one_pipe_for_stdout_and_stderr(NODE);
    wait_until_it_answers(&node, GET, MISS);
    drop(log_reader);

    assert_eq!(
        answer(node.port, NOT_A_REQUEST).as_deref(),
        Some(&b"En"[..])
    );
    assert_it_survives_the_line_about_the_refusal(&mut node);

    assert_it_goes_on_answering(&mut node, GET, MISS);
}

#[test]
fn a_discovery_whose_stdout_and_stderr_were_closed_answers_after_a_request_it_refused() {
    let (mut discovery, log_reader) = start_with_one_pipe_for_stdout_and_stderr(DISCOVERY);
    wait_until_it_answers(&discovery, LIST, BUSY);
    drop(log_reader);

    assert_eq!(
        answer(discovery.port, NOT_A_REQUEST).as_deref(),
        Some(&b"Ed"[..])
    );
    assert_it_survives_the_line_about_the_refusal(&mut discovery);

    assert_it_goes_on_answering(&mut discovery, LIST, BUSY);
}

#[test]
fn a_node_started_with_stdout_closed_serves() {
    let mut node = start_with_stdout_closed(NODE, &["--metrics-port", "0"]);

    wait_until_it_answers(&node, GET, MISS);
    assert_it_goes_on_answering(&mut node, GET, MISS);
}

#[test]
fn a_discovery_started_with_stdout_closed_serves() {
    let mut discovery = start_with_stdout_closed(DISCOVERY, &[]);

    wait_until_it_answers(&discovery, LIST, BUSY);
    assert_it_goes_on_answering(&mut discovery, LIST, BUSY);
}

#[test]
fn a_proxy_started_with_stdout_closed_serves() {
    let discovery = start(DISCOVERY, &[], Stdio::null(), Stdio::null());
    wait_until_it_answers(&discovery, LIST, BUSY);
    let discovery_addr = format!("127.0.0.1:{}", discovery.port);

    let mut proxy = start_with_stdout_closed(PROXY, &["--discovery", &discovery_addr]);

    wait_until_it_answers(&proxy, GET, BUSY);
    assert_it_goes_on_answering(&mut proxy, GET, BUSY);
}

#[test]
fn a_node_whose_stdout_was_closed_reports_each_line_it_dropped() {
    let (mut node, metrics_port) = start_with_metrics(NODE, &[], Stdio::piped(), Stdio::null());
    wait_until_it_answers(&node, GET, MISS);
    drop(node.child.stdout.take().unwrap());

    assert_it_goes_on_answering(&mut node, GET, MISS);

    let accepted_connections_it_could_not_log = 3;
    wait_until_it_reports(metrics_port, NODE_DROPPED_LOG_LINES, |dropped| {
        dropped == accepted_connections_it_could_not_log
    });
}

#[test]
fn a_node_whose_log_pipe_has_a_reader_reports_no_dropped_line() {
    let (mut node, metrics_port, _log_reader) = start_with_metrics_and_one_log_pipe(NODE, &[]);
    wait_until_it_answers(&node, GET, MISS);

    assert_eq!(
        answer(node.port, NOT_A_REQUEST).as_deref(),
        Some(&b"En"[..])
    );
    assert_it_survives_the_line_about_the_refusal(&mut node);
    assert_it_goes_on_answering(&mut node, GET, MISS);

    assert_eq!(
        wait_until_it_reports(metrics_port, NODE_DROPPED_LOG_LINES, |_| true),
        0
    );
}

#[test]
fn a_discovery_whose_stdout_and_stderr_were_closed_reports_the_line_it_dropped() {
    let (mut discovery, metrics_port, log_reader) =
        start_with_metrics_and_one_log_pipe(DISCOVERY, &[]);
    wait_until_it_answers(&discovery, LIST, BUSY);
    drop(log_reader);

    assert_eq!(
        answer(discovery.port, NOT_A_REQUEST).as_deref(),
        Some(&b"Ed"[..])
    );
    assert_it_goes_on_answering(&mut discovery, LIST, BUSY);

    let refusals_it_could_not_log = 1;
    wait_until_it_reports(metrics_port, DISCOVERY_DROPPED_LOG_LINES, |dropped| {
        dropped == refusals_it_could_not_log
    });
}

#[test]
fn a_discovery_whose_log_pipe_has_a_reader_reports_no_dropped_line() {
    let (mut discovery, metrics_port, _log_reader) =
        start_with_metrics_and_one_log_pipe(DISCOVERY, &[]);
    wait_until_it_answers(&discovery, LIST, BUSY);

    assert_eq!(
        answer(discovery.port, NOT_A_REQUEST).as_deref(),
        Some(&b"Ed"[..])
    );
    assert_it_survives_the_line_about_the_refusal(&mut discovery);

    assert_eq!(
        wait_until_it_reports(metrics_port, DISCOVERY_DROPPED_LOG_LINES, |_| true),
        0
    );
}

#[test]
fn a_proxy_started_with_stdout_closed_reports_the_startup_lines_it_dropped() {
    let discovery = start(DISCOVERY, &[], Stdio::null(), Stdio::null());
    wait_until_it_answers(&discovery, LIST, BUSY);
    let discovery_addr = format!("127.0.0.1:{}", discovery.port);

    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let (mut proxy, metrics_port) = start_with_metrics(
        PROXY,
        &["--discovery", &discovery_addr],
        writer.into(),
        Stdio::null(),
    );

    wait_until_it_answers(&proxy, GET, BUSY);
    assert_it_goes_on_answering(&mut proxy, GET, BUSY);

    wait_until_it_reports(metrics_port, PROXY_DROPPED_LOG_LINES, |dropped| dropped > 0);
}

#[test]
fn a_proxy_whose_log_pipe_has_a_reader_reports_no_dropped_line() {
    let discovery = start(DISCOVERY, &[], Stdio::null(), Stdio::null());
    wait_until_it_answers(&discovery, LIST, BUSY);
    let discovery_addr = format!("127.0.0.1:{}", discovery.port);

    let (mut proxy, metrics_port, _log_reader) =
        start_with_metrics_and_one_log_pipe(PROXY, &["--discovery", &discovery_addr]);

    wait_until_it_answers(&proxy, GET, BUSY);
    assert_it_goes_on_answering(&mut proxy, GET, BUSY);

    assert_eq!(
        wait_until_it_reports(metrics_port, PROXY_DROPPED_LOG_LINES, |_| true),
        0
    );
}
