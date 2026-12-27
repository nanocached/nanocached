#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

struct Proxy {
    child: Child,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_discovery() -> (String, mpsc::Receiver<u8>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (frames_tx, frames_rx) = mpsc::channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let frames_tx = frames_tx.clone();
            thread::spawn(move || serve_discovery(stream, &frames_tx));
        }
    });
    (addr, frames_rx)
}

fn serve_discovery(mut stream: TcpStream, frames: &mpsc::Sender<u8>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut kind = [0u8; 1];
    if stream.read_exact(&mut kind).is_err() {
        return;
    }
    let _ = frames.send(kind[0]);
    if kind[0] == b'Y' {
        let _ = stream.write_all(b"R\n");
    }
}

fn wait_for_frame(frames: &mpsc::Receiver<u8>, kind: u8, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match frames.recv_timeout(left) {
            Ok(received) if received == kind => return,
            Ok(_) => {}
            Err(_) => panic!("{what}"),
        }
    }
}

#[test]
fn a_proxy_whose_stdout_was_closed_deregisters_and_exits_cleanly_on_sigterm() {
    let (discovery, frames) = start_discovery();
    let child = Command::new(env!("CARGO_BIN_EXE_nanocached-proxy"))
        .args(["--discovery", &discovery])
        .args(["--host", "127.0.0.1", "--port", "0"])
        .env_remove("NANOCACHED_AUTH_SECRET")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the proxy binary starts");
    let mut proxy = Proxy { child };

    let mut stdout_lines = BufReader::new(proxy.child.stdout.take().unwrap()).lines();
    assert!(
        stdout_lines
            .by_ref()
            .map_while(Result::ok)
            .any(|line| line.contains("nanocached-proxy listening on ")),
        "the proxy did not log its listening address"
    );
    wait_for_frame(&frames, b'Y', "the proxy never announced itself");
    drop(stdout_lines);

    assert!(
        Command::new("kill")
            .args(["-TERM", &proxy.child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = proxy.child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "the proxy did not stop within 10 s of SIGTERM"
        );
        thread::sleep(Duration::from_millis(20));
    };
    wait_for_frame(
        &frames,
        b'Z',
        "the proxy stopped without deregistering from discovery",
    );
    assert!(
        status.success(),
        "a completed drain must exit with success: {status}"
    );
}
