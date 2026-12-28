//! The node's per-connection log lines are rate-limited (issue #1028): a
//! burst of connections produces a bounded number of `accepted connection`
//! lines plus a summary that accounts for the rest, instead of one line per
//! connection written synchronously on the runtime thread. Checked on the
//! real binary, since the limit lives in the accept path, not in a function
//! a unit test can call.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Connections in the burst. Far more than one second's budget of lines,
/// few enough that the burst itself takes well under a second on loopback.
const BURST: usize = 300;

struct Node {
    child: Child,
    stdout: Arc<Mutex<String>>,
    stderr: Arc<Mutex<String>>,
}

impl Drop for Node {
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

fn start_node(port: u16) -> Node {
    start_node_with(port, &[])
}

fn start_node_with(port: u16, extra: &[&str]) -> Node {
    let mut child = Command::new(env!("CARGO_BIN_EXE_nanocached-node"))
        .args(["--host", "127.0.0.1", "--port", &port.to_string()])
        .args(extra)
        .env_remove("NANOCACHED_AUTH_SECRET")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the node binary starts");
    let stdout = collect(child.stdout.take().expect("stdout is piped"));
    let stderr = collect(child.stderr.take().expect("stderr is piped"));
    Node {
        child,
        stdout,
        stderr,
    }
}

fn collect(pipe: impl Read + Send + 'static) -> Arc<Mutex<String>> {
    let text = Arc::new(Mutex::new(String::new()));
    let sink = Arc::clone(&text);
    thread::spawn(move || {
        for line in BufReader::new(pipe).lines().map_while(Result::ok) {
            let mut sink = sink.lock().unwrap();
            sink.push_str(&line);
            sink.push('\n');
        }
    });
    text
}

fn connect_until_listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !connect_once(port) {
        assert!(
            Instant::now() < deadline,
            "the node did not start listening"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Connects and closes at once; the node logs the accept and reads EOF.
fn connect_once(port: u16) -> bool {
    TcpStream::connect(("127.0.0.1", port)).is_ok()
}

const TIME_TO_HANDLE_THE_BURST: Duration = Duration::from_millis(300);
const REST_OF_THE_QUIET_SECOND: Duration = Duration::from_millis(900);

fn windows_begun_since(started: Instant) -> usize {
    started.elapsed().as_secs() as usize + 1
}

fn accepted_individually(log: &str) -> usize {
    log.matches("INFO accepted connection from ").count()
}

#[test]
fn a_burst_of_connections_is_logged_in_a_bounded_number_of_lines_that_still_add_up() {
    let port = free_port();
    let node = start_node(port);
    let before_any_connection = Instant::now();

    // The first accepted connection doubles as the readiness check.
    connect_until_listening(port);
    for _ in 1..BURST {
        assert!(connect_once(port), "a connection in the burst was refused");
    }
    thread::sleep(TIME_TO_HANDLE_THE_BURST);
    let log_after_the_burst = node.stdout.lock().unwrap().clone();
    let windows_after_the_burst = windows_begun_since(before_any_connection);

    // A quiet second, then one more connection: the line it is admitted on
    // carries the summary of everything the burst's window dropped.
    thread::sleep(REST_OF_THE_QUIET_SECOND);
    assert!(connect_once(port));
    thread::sleep(Duration::from_millis(500));

    let log = node.stdout.lock().unwrap().clone();
    let windows = windows_begun_since(before_any_connection);
    let individually = accepted_individually(&log);
    let summarised: usize = log
        .lines()
        .filter_map(|line| {
            line.strip_prefix("INFO ")?
                .strip_suffix(" more connections accepted (not logged individually)")?
                .parse::<usize>()
                .ok()
        })
        .sum();

    assert!(
        summarised > 0,
        "the burst must exceed the budget and be summarised; log:\n{log}"
    );
    for (seen, windows) in [
        (&log_after_the_burst, windows_after_the_burst),
        (&log, windows),
    ] {
        let individually = accepted_individually(seen);
        assert!(
            individually <= windows * 50,
            "{individually} lines logged individually in {windows} windows; log:\n{seen}"
        );
    }
    assert_eq!(
        individually + summarised,
        BURST + 1,
        "every accepted connection is either logged or counted; log:\n{log}"
    );
}

fn reply_until_closed(port: u16, frame: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("a connection was refused");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(frame).unwrap();
    let mut reply = Vec::new();
    let _ = stream.read_to_end(&mut reply);
    reply
}

#[test]
fn a_flood_of_wrong_membership_tokens_is_logged_in_a_bounded_number_of_lines_that_still_add_up() {
    let port = free_port();
    let unreachable_discovery = format!("127.0.0.1:{}", free_port());
    let node = start_node_with(port, &["--discovery", &unreachable_discovery]);
    connect_until_listening(port);

    let frames = [
        ("M", &b"M 1 1 1 0 2 1\ntnaj"[..]),
        ("X", &b"X 1 1\ntn"[..]),
        ("U", &b"U 0 1 1 1\ntkv"[..]),
        ("u", &b"u 0 1 1\ntk"[..]),
        ("f", &b"f 0 1 A\nt"[..]),
    ];
    let started = Instant::now();
    for (command, frame) in frames {
        for _ in 0..BURST {
            assert_eq!(reply_until_closed(port, frame), b"R\n", "{command}");
        }
    }
    let windows = started.elapsed().as_secs() as usize + 1;
    thread::sleep(Duration::from_millis(1_200));
    assert_eq!(reply_until_closed(port, frames[0].1), b"R\n");
    thread::sleep(Duration::from_millis(500));

    let log = node.stderr.lock().unwrap().clone();
    let individually = log
        .lines()
        .filter(|line| line.starts_with("WARN rejected "))
        .count();
    let summarised: usize = log
        .lines()
        .filter_map(|line| {
            line.strip_prefix("WARN ")?
                .strip_suffix(" more rejections (not logged individually)")?
                .parse::<usize>()
                .ok()
        })
        .sum();
    assert!(
        individually <= windows * 50 + 1,
        "{individually} rejections logged individually in {windows} windows; log:\n{log}"
    );
    assert_eq!(
        individually + summarised,
        frames.len() * BURST + 1,
        "every rejection is either logged or counted; log:\n{log}"
    );
}
