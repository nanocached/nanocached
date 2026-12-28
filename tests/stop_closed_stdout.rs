#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const NODE: &str = env!("CARGO_BIN_EXE_nanocached-node");
const DISCOVERY: &str = env!("CARGO_BIN_EXE_nanocached-discovery");
const DISCOVERY_STARTUP_GRACE: Duration = Duration::from_secs(15);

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

fn start(binary: &str, extra: &[&str]) -> Server {
    let port = free_port();
    let child = Command::new(binary)
        .args(["--host", "127.0.0.1", "--port", &port.to_string()])
        .args(extra)
        .env_remove("NANOCACHED_AUTH_SECRET")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the binary starts");
    Server { child, port }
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

fn close_stdout(server: &mut Server) {
    drop(server.child.stdout.take().unwrap());
}

fn close_stdout_once_it_shows(stdout: ChildStdout, marker: &'static str, within: Duration) {
    let (closed_tx, closed_rx) = mpsc::channel();
    thread::spawn(move || {
        let shown = BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
            .any(|line| line.contains(marker));
        if shown {
            let _ = closed_tx.send(());
        }
    });
    closed_rx
        .recv_timeout(within)
        .unwrap_or_else(|_| panic!("standard output never showed {marker:?}"));
}

fn stop_with_sigterm(server: &mut Server) -> ExitStatus {
    assert!(
        Command::new("kill")
            .args(["-TERM", &server.child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = server.child.try_wait().unwrap() {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "the server did not stop within 10 s of SIGTERM"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_standalone_node_whose_stdout_was_closed_exits_cleanly_on_sigterm() {
    let mut node = start(NODE, &[]);
    wait_until_it_answers(&node, b"G 4\nname", b"N\n");
    close_stdout(&mut node);

    let status = stop_with_sigterm(&mut node);

    assert!(
        status.success(),
        "a completed shutdown must exit with success: {status}"
    );
}

#[test]
fn a_discovery_whose_stdout_was_closed_exits_cleanly_on_sigterm() {
    let mut discovery = start(DISCOVERY, &[]);
    wait_until_it_answers(&discovery, b"L\n", b"B\n");
    close_stdout(&mut discovery);

    let status = stop_with_sigterm(&mut discovery);

    assert!(
        status.success(),
        "a completed shutdown must exit with success: {status}"
    );
}

#[test]
fn a_cluster_member_whose_stdout_was_closed_leaves_the_cluster_and_exits_cleanly_on_sigterm() {
    let mut discovery = start(DISCOVERY, &[]);
    wait_until_it_answers(&discovery, b"L\n", b"B\n");
    let discovery_stdout = discovery.child.stdout.take().unwrap();
    let discovery_addr = format!("127.0.0.1:{}", discovery.port);
    let mut node = start(NODE, &["--discovery", &discovery_addr]);
    close_stdout_once_it_shows(
        node.child.stdout.take().unwrap(),
        "INFO membership updated from discovery at ",
        DISCOVERY_STARTUP_GRACE + Duration::from_secs(30),
    );

    let status = stop_with_sigterm(&mut node);

    close_stdout_once_it_shows(
        discovery_stdout,
        "INFO node left the cluster: ",
        Duration::from_secs(10),
    );
    assert!(
        status.success(),
        "a completed decommission must exit with success: {status}"
    );
}
