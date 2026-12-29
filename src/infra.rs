//! Connection- and process-level glue shared by `nanocached-node`,
//! `nanocached-proxy` and `nanocached-discovery`: TLS setup, the metrics
//! HTTP responder, shutdown-signal handling, the accept-loop backoff,
//! per-source-IP connection limiting, and the bounded line read and write
//! every untrusted peer goes through. See the crate root docs for what
//! this deliberately excludes (the HRW ring, wire-protocol parsing,
//! `verify-staged-join`).
//!
//! Every item here used to be an independently maintained copy per binary
//! (three or four, depending on the item); consolidating them removes the
//! risk of the copies quietly drifting apart the way `is_fd_exhaustion`'s
//! non-Unix behavior once had (`nanocached-node`'s copy always backed off
//! on a non-Unix accept error, the others never did — inert today since
//! CI and every deployment target are Unix, but exactly the kind of
//! divergence duplicated infra invites over time). This module now backs
//! every caller with the more conservative always-back-off behavior.

use bytes::{Buf, BytesMut};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WantsServerCert;
use rustls::{ClientConfig, ConfigBuilder, RootCertStore, ServerConfig, WantsVerifier};
use socket2::{SockRef, TcpKeepalive};
use std::collections::HashMap;
use std::io;
use std::io::BufReader;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

/// Writes one line to standard output like `println!`, except that a line
/// standard output does not take (a pipe whose reader is gone) is dropped
/// and counted in `dropped_log_lines` where `println!` panics.
#[macro_export]
macro_rules! println_unless_stdout_is_closed {
    ($($line:tt)*) => {{
        use ::std::io::Write as _;
        if writeln!(::std::io::stdout(), $($line)*).is_err() {
            $crate::infra::count_dropped_log_line();
        }
    }};
}

/// The standard-error counterpart of `println_unless_stdout_is_closed!`.
#[macro_export]
macro_rules! eprintln_unless_stderr_is_closed {
    ($($line:tt)*) => {{
        use ::std::io::Write as _;
        if writeln!(::std::io::stderr(), $($line)*).is_err() {
            $crate::infra::count_dropped_log_line();
        }
    }};
}

static DROPPED_LOG_LINES: AtomicU64 = AtomicU64::new(0);

/// Records one line that `println_unless_stdout_is_closed!` or
/// `eprintln_unless_stderr_is_closed!` dropped. Public only for those
/// macros.
#[doc(hidden)]
pub fn count_dropped_log_line() {
    DROPPED_LOG_LINES.fetch_add(1, Ordering::Relaxed);
}

/// How many log lines this process dropped since it started because
/// standard output or standard error did not take them: the value of each
/// binary's `…_log_lines_dropped_total` metric.
pub fn dropped_log_lines() -> u64 {
    DROPPED_LOG_LINES.load(Ordering::Relaxed)
}
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf,
};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// The process's command-line arguments after the program name, each
/// required to be valid UTF-8. `std::env::args()` panics on the first one
/// that is not, so a mistyped path (say, `--tls-cert` given a file name
/// with a stray byte) took the process down with a backtrace and exit code
/// 101 instead of the usage error every other bad option gets.
pub fn command_line_args() -> Result<Vec<String>, String> {
    utf8_args(std::env::args_os().skip(1))
}

/// `command_line_args` on already-read arguments, so the not-UTF-8 case
/// can be tested without touching the process argv.
pub fn utf8_args(raw: impl Iterator<Item = std::ffi::OsString>) -> Result<Vec<String>, String> {
    raw.map(|argument| {
        argument.into_string().map_err(|argument| {
            format!(
                "command-line argument is not valid UTF-8: {}",
                argument.to_string_lossy()
            )
        })
    })
    .collect()
}

// ─── TCP keepalive ─────────────────────────────────────────────────────

/// Reads the shared auth secret `name` from the environment: unset or empty
/// means no secret (authentication is not required), a value that is set
/// but not valid UTF-8 is an error. It used to count as unset: every SDK
/// sends its secret as UTF-8, so no client could ever present such a
/// value, and starting without authentication because of it opened the
/// server silently (on a loopback bind without so much as a warning).
pub fn read_env_secret(name: &str) -> Result<Option<String>, String> {
    env_secret_value(name, std::env::var(name))
}

/// `read_env_secret` on an already-read value, so the not-UTF-8 case can
/// be tested without touching the process environment.
pub fn env_secret_value(
    name: &str,
    value: Result<String, std::env::VarError>,
) -> Result<Option<String>, String> {
    match value {
        Ok(secret) if secret.is_empty() => Ok(None),
        Ok(secret) => Ok(Some(secret)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!(
            "{name} is set but is not valid UTF-8; every client sends its secret as UTF-8, so \
             no client could present this one, and it is refused rather than treated as unset \
             (which would start the server without authentication)"
        )),
    }
}

/// Idle time before the kernel sends the first keepalive probe on a
/// connection that [`enable_tcp_keepalive`] was applied to.
pub const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(10);

/// Gap between unanswered keepalive probes.
pub const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Unanswered probes after which the kernel gives up and fails the
/// connection. Together the three constants detect a peer that vanished
/// without a FIN or RST (power loss, hypervisor failure, a partition)
/// after about `10 s + 3 * 5 s = 25 s` on Linux. That is the same order as
/// the 5 s heartbeat and 15 s liveness window: slow enough that a
/// momentary stall does not drop a healthy peer (a probe is answered by
/// the peer's kernel, not its application), fast enough to be far below
/// the minutes a default Linux keepalive (2 h idle) or a migration timeout
/// (60 s and up) would take.
///
/// Not every platform can set the probe count (see `socket2`'s
/// `TcpKeepalive::with_retries`); there the OS default count applies, with
/// the idle time and interval above.
pub const TCP_KEEPALIVE_RETRIES: u32 = 3;

/// Turns on TCP keepalive for an accepted or dialed connection, using the
/// constants above, so a read pending on a peer whose host died silently
/// eventually fails instead of waiting forever. Best effort: the error is
/// returned for the caller to log or ignore.
pub fn enable_tcp_keepalive(stream: &TcpStream) -> io::Result<()> {
    #[allow(unused_mut)]
    let mut keepalive = TcpKeepalive::new()
        .with_time(TCP_KEEPALIVE_IDLE)
        .with_interval(TCP_KEEPALIVE_INTERVAL);
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "illumos",
        target_os = "ios",
        target_os = "visionos",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "tvos",
        target_os = "watchos",
        target_os = "cygwin",
    ))]
    {
        keepalive = keepalive.with_retries(TCP_KEEPALIVE_RETRIES);
    }
    SockRef::from(stream).set_tcp_keepalive(&keepalive)
}

// ─── TLS-or-plaintext streams ──────────────────────────────────────────

/// Wraps either a plain TCP connection or one wrapped in TLS behind a
/// single type, so the rest of a connection handler doesn't need to know
/// which is in play. `P` is always `TcpStream`; `T` is the TLS-wrapped
/// stream type, which differs between the accept side
/// (`tokio_rustls::server::TlsStream`, for connections a process accepts)
/// and the connect side (`tokio_rustls::client::TlsStream`, for
/// connections a process opens outbound).
pub enum MaybeTls<P, T> {
    Plain(P),
    Tls(Box<T>),
}

impl<P: AsyncRead + Unpin, T: AsyncRead + Unpin> AsyncRead for MaybeTls<P, T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            MaybeTls::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            MaybeTls::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl<P: AsyncWrite + Unpin, T: AsyncWrite + Unpin> AsyncWrite for MaybeTls<P, T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            MaybeTls::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            MaybeTls::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            MaybeTls::Plain(stream) => Pin::new(stream).poll_flush(cx),
            MaybeTls::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            MaybeTls::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            MaybeTls::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

pub fn tls_server_config() -> ConfigBuilder<ServerConfig, WantsServerCert> {
    ServerConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .expect("the aws-lc-rs provider supports the default protocol versions")
        .with_no_client_auth()
}

pub fn tls_client_config() -> ConfigBuilder<ClientConfig, WantsVerifier> {
    ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .expect("the aws-lc-rs provider supports the default protocol versions")
}

/// Loads a certificate chain and private key from PEM files and builds a
/// `TlsAcceptor` for terminating incoming TLS connections.
pub fn load_tls_acceptor(cert_path: &str, key_path: &str) -> io::Result<TlsAcceptor> {
    let certs = load_cert_chain(cert_path)?;
    let key = load_private_key(key_path)?;

    let config = tls_server_config()
        .with_single_cert(certs, key)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;

    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Loads CA certificates from a PEM file and builds a `TlsConnector` that
/// trusts only those CAs (not the system trust store), for a process's own
/// outbound connections to another nanocached process's TLS-secured port.
pub fn load_tls_connector(ca_path: &str) -> io::Result<TlsConnector> {
    let certs = load_cert_chain(ca_path)?;
    let mut roots = RootCertStore::empty();

    for cert in certs {
        roots
            .add(cert)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    }
    // An empty file, a file that is not PEM, or a private key given by
    // mistake all parse to no certificates at all. A connector with no
    // roots used to be built from that and the process started normally;
    // every outbound handshake then failed with an unknown-issuer error,
    // which pointed at the peer rather than at this file.
    if roots.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "no certificate found in {ca_path}: --tls-ca must be a PEM file with at least one CA certificate"
            ),
        ));
    }

    let config = tls_client_config()
        .with_root_certificates(roots)
        .with_no_client_auth();

    Ok(TlsConnector::from(Arc::new(config)))
}

fn load_cert_chain(path: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let file = std::fs::File::open(path)?;
    rustls_pemfile::certs(&mut BufReader::new(file)).collect()
}

fn load_private_key(path: &str) -> io::Result<PrivateKeyDer<'static>> {
    let file = std::fs::File::open(path)?;
    rustls_pemfile::private_key(&mut BufReader::new(file))?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no private key found in {path}"),
        )
    })
}

/// Checks that `addr` is a `host:port` address a connect can use: a
/// non-empty host (a bracketed one if it is an IPv6 address, so the
/// port's `:` is unambiguous) and a port from 1 to 65535. Used on the
/// `--discovery` lists at startup, where an address without a port was
/// otherwise accepted and only failed every connect attempt later
/// ("invalid socket address"), leaving a node that never joined or a proxy
/// that never had a roster, with nothing but a retrying log line to say
/// why. A host name is not resolved here: DNS may not be up yet at start.
pub fn check_host_port(addr: &str) -> Result<(), String> {
    let invalid = |why: &str| format!("{addr:?} is not a host:port address: {why}");
    let Some((host, port)) = addr.rsplit_once(':') else {
        return Err(invalid("no port"));
    };
    match port.parse::<u16>() {
        Ok(0) => return Err(invalid("port 0")),
        Ok(_) => {}
        Err(_) => return Err(invalid("the port is not a number from 1 to 65535")),
    }
    if host.is_empty() {
        return Err(invalid("no host"));
    }
    if host.contains(':') {
        let brackets = "an IPv6 host must be in brackets, as in [::1]:8357";
        let Some(inner) = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
        else {
            return Err(invalid(brackets));
        };
        // Parsed as the `SocketAddrV6` the connect itself parses, so a
        // link-local host with a numeric scope id (`[fe80::1%2]:8357`)
        // passes; `Ipv6Addr` has no zone and refused it. A named zone
        // (`%eth0`) is refused by that parse and by the resolver alike,
        // so it could never connect.
        if addr.parse::<SocketAddrV6>().is_err() {
            return Err(invalid(match inner.split_once('%') {
                Some((ip, _)) if ip.parse::<Ipv6Addr>().is_ok() => {
                    "an IPv6 scope id must be a number, as in [fe80::1%2]:8357"
                }
                _ => brackets,
            }));
        }
    }
    Ok(())
}

/// Parses the host portion of a `host:port` address into a TLS server name
/// for certificate verification, accepting either a DNS name or IP address.
/// A bracketed IPv6 host (`[::1]:8356`, required so the port's `:` is
/// unambiguous) has its brackets stripped before conversion — left in,
/// `ServerName::try_from` rejects the string both as an IP (brackets
/// aren't part of the address) and as a DNS name (`[`/`]` aren't valid
/// there either), so TLS to an IPv6 address would otherwise always fail.
pub fn server_name_from_addr(addr: &str) -> io::Result<ServerName<'static>> {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    let host = match host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        // A link-local host's scope id (`[fe80::1%2]:8356`) picks the
        // interface to dial out of; it is not part of the address a
        // certificate names, and `ServerName` refuses it.
        Some(inner) => inner.split_once('%').map_or(inner, |(ip, _)| ip),
        None => host,
    };

    ServerName::try_from(host.to_string()).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid TLS server name {host:?}: {error}"),
        )
    })
}

/// Connects to `addr`, upgrading to TLS first if `tls_connector` is set.
/// There is no plaintext fallback: if TLS is configured and the handshake
/// fails, the connection attempt fails too. `connect_timeout` bounds the
/// TCP connect; `tls_handshake_timeout` bounds the handshake — the caller's
/// own constants (each binary tunes these independently, and shrinks them
/// under test).
///
/// Not used by `nanocached-proxy`'s own outbound dials: those bound the
/// whole connect-plus-handshake-plus-first-exchange sequence with one
/// outer `timeout()` at the call site instead of per-leg timeouts here, a
/// deliberately different composition (a peer slow on the TCP connect
/// leaves proportionally less time for the rest of the exchange, rather
/// than each leg getting a fresh budget) — so proxy keeps its own
/// `connect_upstream`.
pub async fn connect_client_stream(
    addr: &str,
    tls_connector: Option<&TlsConnector>,
    connect_timeout: Duration,
    tls_handshake_timeout: Duration,
) -> io::Result<MaybeTls<TcpStream, tokio_rustls::client::TlsStream<TcpStream>>> {
    let stream = connect_tcp(addr, connect_timeout).await?;
    wrap_client_stream(addr, stream, tls_connector, tls_handshake_timeout).await
}

/// The TCP half of `connect_client_stream`: a caller that has to tell a
/// peer it could not reach from one that took the connection and then
/// stalled (in the TLS handshake or later) calls the two halves itself.
pub async fn connect_tcp(addr: &str, connect_timeout: Duration) -> io::Result<TcpStream> {
    let stream = timeout(connect_timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

/// The TLS half of `connect_client_stream`, over a connected `stream`.
pub async fn wrap_client_stream(
    addr: &str,
    stream: TcpStream,
    tls_connector: Option<&TlsConnector>,
    tls_handshake_timeout: Duration,
) -> io::Result<MaybeTls<TcpStream, tokio_rustls::client::TlsStream<TcpStream>>> {
    match tls_connector {
        Some(connector) => {
            let server_name = server_name_from_addr(addr)?;
            let tls_stream = timeout(
                tls_handshake_timeout,
                connector.connect(server_name, stream),
            )
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out"))??;

            Ok(MaybeTls::Tls(Box::new(tls_stream)))
        }
        None => Ok(MaybeTls::Plain(stream)),
    }
}

// ─── shutdown and accept-loop backoff ──────────────────────────────────

/// SIGTERM or ctrl-c.
pub async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;

        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }

    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

/// Whether `error` (from a failed `listener.accept()`) looks like the
/// process (EMFILE) or the whole system (ENFILE) being out of file
/// descriptors — the two `accept` failures worth backing off from rather
/// than retrying immediately. Unix-only: there's no portable stable
/// `ErrorKind` for either, and this project's Docker images and dev
/// platforms (Linux, macOS) share these errno values.
pub fn is_fd_exhaustion(error: &io::Error) -> bool {
    #[cfg(unix)]
    {
        matches!(error.raw_os_error(), Some(23) | Some(24)) // ENFILE, EMFILE
    }

    #[cfg(not(unix))]
    {
        let _ = error;
        false
    }
}

/// Whether an accept loop should pause briefly (`ACCEPT_ERROR_BACKOFF`)
/// after `error` rather than immediately retrying `accept`. On Unix this
/// is exactly `is_fd_exhaustion`: any other accept failure there
/// (`ECONNABORTED` and friends) is typically a one-off, per-connection
/// condition safe to retry right away. On non-Unix targets — no portable
/// stable `ErrorKind` for the underlying errno — every accept error backs
/// off instead: more conservative than the Unix check (an occasional
/// one-off failure there now also pays the pause), but a bounded 100ms
/// delay per failed accept is a small cost to avoid an unbounded
/// busy-loop on a sustained one.
pub fn should_backoff_after_accept_error(error: &io::Error) -> bool {
    is_fd_exhaustion(error) || cfg!(not(unix))
}

/// Backoff after an accept() failure recognized by
/// `should_backoff_after_accept_error`.
pub const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

// ─── metrics HTTP responder ─────────────────────────────────────────────

/// Metrics/health/ready connections a listener accepts at once — a small,
/// fixed cap dedicated to that listener, independent of any client
/// connection limit (which is only ever read for a connection-count
/// gauge, never governs this listener). A scrape storm or a stuck
/// orchestrator probe on this port shouldn't be able to spawn an
/// unbounded number of tasks. Fixed rather than a CLI flag: this port
/// only ever sees a handful of legitimate scrapers (Prometheus, a load
/// balancer's health check), never client traffic, so there's no
/// per-deployment tuning need to expose.
pub const METRICS_MAX_CONNECTIONS: usize = 16;

/// Bounded read of one HTTP request head; the GET path, or an error.
/// Anything that isn't a small, well-formed GET is an error — every
/// caller's metrics listener is a scrape endpoint, not a web server.
pub async fn read_http_request_path(stream: &mut TcpStream) -> io::Result<String> {
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        if head.len() > 8192 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversized http request head",
            ));
        }
        let bytes_read = stream.read(&mut chunk).await?;
        if bytes_read == 0 {
            break;
        }
        head.extend_from_slice(&chunk[..bytes_read]);
    }

    let head = String::from_utf8_lossy(&head);
    let request_line = head.lines().next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    match (parts.next(), parts.next()) {
        (Some("GET"), Some(path)) => Ok(path.to_string()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a GET request",
        )),
    }
}

pub async fn write_http_response(
    stream: &mut TcpStream,
    status: &str,
    body: &str,
) -> io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

// ─── bounded line reading and writing ───────────────────────────────────

/// Reads one `\n`-terminated line into `line` (cleared first, the newline
/// kept), bounded two ways: it errors with `InvalidData` if the line would
/// exceed `limit` bytes (newline included) before the newline arrives, and
/// with `TimedOut` if the newline has not arrived by `deadline`. EOF before
/// the newline is `UnexpectedEof`.
///
/// This is the one way to read an untrusted line. `read_line` and
/// `read_until` grow without bound, and a timeout wrapped around each read
/// is re-armed by every byte a peer trickles in, so neither stops a hostile
/// or broken peer from holding the task and its memory; both mistakes were
/// made again with each new reader (`clippy.toml` rejects the raw calls).
/// The deadline is an absolute instant, so a caller reading several lines
/// can share one deadline across them.
pub async fn read_line_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
    deadline: Instant,
    line: &mut Vec<u8>,
) -> io::Result<()> {
    line.clear();
    loop {
        let available = timeout_at(deadline, reader.fill_buf())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "line read timed out"))??;
        if available.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before the end of the line",
            ));
        }
        let (take, complete) = match available.iter().position(|byte| *byte == b'\n') {
            Some(position) => (position + 1, true),
            None => (available.len(), false),
        };
        if line.len() + take > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "line exceeded its size cap",
            ));
        }
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if complete {
            return Ok(());
        }
    }
}

/// Gives a plain reader the `AsyncBufRead` face `read_line_bounded` needs
/// while keeping its surplus in a caller-owned buffer, for the readers that
/// parse a line and then the bytes behind it out of one shared `BytesMut`
/// (the proxy's backend and discovery clients). Whatever a read pulled in
/// past the newline stays in `carry` for the next one.
pub struct CarryReader<'a, S> {
    stream: &'a mut S,
    carry: &'a mut BytesMut,
}

impl<'a, S> CarryReader<'a, S> {
    pub fn new(stream: &'a mut S, carry: &'a mut BytesMut) -> Self {
        CarryReader { stream, carry }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for CarryReader<'_, S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.carry.is_empty() {
            let take = this.carry.len().min(buf.remaining());
            buf.put_slice(&this.carry[..take]);
            this.carry.advance(take);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut *this.stream).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + Unpin> AsyncBufRead for CarryReader<'_, S> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        if this.carry.is_empty() {
            let mut chunk = [0u8; 4096];
            let mut read = ReadBuf::new(&mut chunk);
            match Pin::new(&mut *this.stream).poll_read(cx, &mut read) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => this.carry.extend_from_slice(read.filled()),
            }
        }
        Poll::Ready(Ok(&this.carry[..]))
    }

    fn consume(self: Pin<&mut Self>, amount: usize) {
        self.get_mut().carry.advance(amount);
    }
}

/// `write_all` bounded by `limit`: a peer that accepts the connection but
/// stops draining its receive buffer (crashed-but-open, black-holed, or
/// hostile) would otherwise park the write, and whatever permit or queue
/// slot the task holds, forever.
///
/// The write is flushed too, inside the same bound. `write_all` over TLS
/// can finish with ciphertext still in the TLS writer's buffer — tokio-rustls
/// reports a write as done once the plaintext is accepted, even when the
/// socket was full — and neither a later read nor the end of the task sends
/// it, so the tail of a reply larger than the socket buffers would never
/// reach a slow reader. Over plain TCP the flush does nothing.
pub async fn write_all_within<W: AsyncWrite + Unpin>(
    writer: &mut W,
    data: &[u8],
    limit: Duration,
) -> io::Result<()> {
    timeout(limit, async {
        writer.write_all(data).await?;
        writer.flush().await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "write timed out"))?
}

// ─── startup exposure warning ───────────────────────────────────────────

/// Whether a server bound to `local` with (`has_secret`) or without a
/// shared secret can be reached from off this machine by anyone who can
/// open a connection. Judged on the address the listener actually bound,
/// not on the `--host` string: a hostname resolves to whatever was
/// bound. Any non-loopback address counts, not only a public one — the
/// question is whether the port is reachable from another host, not
/// whether the internet can reach it.
pub fn exposed_without_secret(local: SocketAddr, has_secret: bool) -> bool {
    // `::ffff:127.0.0.1` is loopback, but `Ipv6Addr::is_loopback` says no.
    !has_secret && !local.ip().to_canonical().is_loopback()
}

/// Prints one `WARN` line when `exposed_without_secret`. Never stops
/// startup: a container has to listen on `0.0.0.0`, and the platform's
/// network rules (a security group, a NetworkPolicy, a firewall) are a
/// legitimate way to restrict who connects.
pub fn warn_if_exposed_without_secret(who: &str, local: SocketAddr, has_secret: bool) {
    if exposed_without_secret(local, has_secret) {
        eprintln_unless_stderr_is_closed!(
            "{who}: WARN listening on {local} with no auth secret: anyone who can reach this \
             port can read and write every entry; set NANOCACHED_AUTH_SECRET, or make sure the \
             network (security group, NetworkPolicy, firewall) restricts who can connect"
        );
    }
}

// ─── connection log rate limit ──────────────────────────────────────────

/// Bounds how many log lines of one kind a process writes per window, so a
/// flood of connections cannot turn into a flood of `println!`s: those are
/// blocking writes on the runtime thread, and when the log pipe pushes
/// back (a slow journald, a full pipe) every request waits behind them.
/// Lines past the budget are counted, not written; the count is reported
/// in one summary line ahead of the next line the limiter admits.
pub struct LogLimiter {
    budget: u32,
    window: Duration,
    state: Mutex<LogLimiterState>,
}

struct LogLimiterState {
    /// Start of the current window; `None` until the first line.
    window_start: Option<Instant>,
    /// Lines admitted in the current window.
    admitted: u32,
    /// Lines dropped since the last summary.
    suppressed: u64,
}

impl LogLimiter {
    pub const fn new(budget: u32, window: Duration) -> Self {
        Self {
            budget,
            window,
            state: Mutex::new(LogLimiterState {
                window_start: None,
                admitted: 0,
                suppressed: 0,
            }),
        }
    }

    /// Whether the caller may write one line now. `Some(n)` admits it,
    /// with `n` the lines dropped since the last admitted one (`0` most
    /// of the time) for the caller to mention first; `None` means this
    /// window's budget is spent and the line is counted instead.
    pub fn admit(&self) -> Option<u64> {
        self.admit_at(Instant::now())
    }

    pub fn admit_at(&self, now: Instant) -> Option<u64> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let in_window = state
            .window_start
            .is_some_and(|start| now.duration_since(start) < self.window);
        if !in_window {
            state.window_start = Some(now);
            state.admitted = 0;
        }
        if state.admitted < self.budget {
            state.admitted += 1;
            Some(std::mem::take(&mut state.suppressed))
        } else {
            state.suppressed += 1;
            None
        }
    }

    /// Like `take_suppressed`, but only when the window the dropped lines
    /// were counted in has ended by `now`: lines still inside a running
    /// window are left for the next admitted line to mention. For a
    /// periodic sweep that reports the count once the flood has stopped.
    pub fn take_suppressed_after_window(&self, now: Instant) -> u64 {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ended = state
            .window_start
            .is_some_and(|start| now.duration_since(start) >= self.window);
        if ended {
            std::mem::take(&mut state.suppressed)
        } else {
            0
        }
    }

    /// Lines dropped and not yet mentioned in a summary, taken (the count
    /// resets to zero). For a caller that is about to discard the limiter
    /// and would otherwise never report them.
    pub fn take_suppressed(&self) -> u64 {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        std::mem::take(&mut state.suppressed)
    }
}

/// Writes `line` to standard error if `limiter` admits it, after a summary
/// of the `what` dropped since the last one; otherwise only counts it.
pub fn log_limited(limiter: &LogLimiter, what: &str, line: std::fmt::Arguments<'_>) {
    let Some(suppressed) = limiter.admit() else {
        return;
    };
    if suppressed > 0 {
        eprintln_unless_stderr_is_closed!(
            "WARN {suppressed} more {what} (not logged individually)"
        );
    }
    eprintln_unless_stderr_is_closed!("{line}");
}

/// The standard-output counterpart of `log_limited`.
pub fn log_info_limited(limiter: &LogLimiter, what: &str, line: std::fmt::Arguments<'_>) {
    let Some(suppressed) = limiter.admit() else {
        return;
    };
    if suppressed > 0 {
        println_unless_stdout_is_closed!("INFO {suppressed} more {what} (not logged individually)");
    }
    println_unless_stdout_is_closed!("{line}");
}

// ─── constant-time comparison ───────────────────────────────────────────

/// Compares two byte strings without leaking, via timing, how many leading
/// bytes matched. Length differs openly (no secret ever has a length worth
/// hiding), but once lengths match, every byte is compared regardless of
/// earlier mismatches.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }

    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }

    diff == 0
}

// ─── per-source-IP connection limiting ──────────────────────────────────

/// Live connection counts per source, shared between an accept loop and
/// the `PerIpConnectionGuard`s it hands out. Keyed by `per_ip_key`, not by
/// the raw peer address.
pub type PerIpConnections = Arc<Mutex<HashMap<IpAddr, usize>>>;

/// The key a peer address is counted under. IPv4 is itself. IPv6 is its
/// /64 prefix: the smallest allocation an ISP or cloud hands one customer
/// or host, so a single one can't claim a distinct key per connection
/// (2^64 addresses) and walk around the cap. An IPv4-mapped IPv6 address
/// (`::ffff:a.b.c.d`, what a dual-stack listener reports for an IPv4
/// peer) is counted as the IPv4 address it carries.
pub fn per_ip_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(Ipv6Addr::from(u128::from(v6) & (!0u128 << 64))),
        },
    }
}

/// Held by one accepted connection for as long as it counts against its
/// source IP's cap; decrements (and, once it reaches zero, removes) that
/// IP's entry on drop.
pub struct PerIpConnectionGuard {
    counts: PerIpConnections,
    ip: IpAddr,
}

impl Drop for PerIpConnectionGuard {
    fn drop(&mut self) {
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if let Some(count) = counts.get_mut(&self.ip) {
            *count -= 1;
            if *count == 0 {
                // Don't let a long-lived process accumulate one entry per
                // distinct IP that has ever connected, most of which will
                // never connect again.
                counts.remove(&self.ip);
            }
        }
    }
}

/// Reserves one of `cap` slots for `ip` (see `per_ip_key` for what counts
/// as one source), or `None` if it's already at the cap.
pub fn try_acquire_per_ip(
    counts: &PerIpConnections,
    ip: IpAddr,
    cap: usize,
) -> Option<PerIpConnectionGuard> {
    let ip = per_ip_key(ip);
    let mut guard = counts
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    let count = guard.entry(ip).or_insert(0);
    if *count >= cap {
        return None;
    }
    *count += 1;
    drop(guard);

    Some(PerIpConnectionGuard {
        counts: Arc::clone(counts),
        ip,
    })
}

/// How long, and how much, `reject_over_limit` reads after its busy reply
/// so the peer's own close arrives before ours. Tight on purpose: this
/// runs once per rejected connection, which is to say under a flood.
const BUSY_REPLY_DRAIN_WINDOW: Duration = Duration::from_millis(200);
const BUSY_REPLY_DRAIN_LIMIT: usize = 8 * 1024;

/// Best-effort busy reply on `stream` before the caller drops it — for an
/// over-limit rejection (a global connection cap, or, per source IP,
/// `try_acquire_per_ip`'s cap). `busy_reply` is the wire bytes for that
/// (every caller's own encoding of a "busy" response — `b"B\n"` on every
/// binary today, but this stays agnostic of any one binary's response
/// type). A TLS-configured listener has no plaintext channel to answer on
/// before the handshake completes (no plaintext fallback once TLS is set)
/// — it just closes. A plaintext listener can still reply on the raw
/// stream. Bounded by `tls_handshake_timeout` (the caller's own constant,
/// reused rather than a new one: a peer that never reads this reply must
/// not leak the task by leaving the write pending indefinitely — the same
/// reasoning as the handshake itself).
///
/// After the reply the write side is shut down and whatever the peer
/// has already sent is read and discarded, briefly
/// (`BUSY_REPLY_DRAIN_WINDOW`, `BUSY_REPLY_DRAIN_LIMIT`), until it
/// closes. A client sends its `A` frame the moment it connects, so by
/// the time the reply is written those bytes are sitting unread in the
/// socket's receive buffer, and closing a socket with unread bytes sends
/// a reset rather than a FIN. With the reply written and the socket then
/// dropped, a client that had already sent `A 0 T R\n` read "connection
/// reset by peer" and never the reply, on macOS and on Linux alike (the
/// server test that pins this failed every run without the drain on
/// both). Draining first makes the close a FIN that follows the reply.
///
/// `log` writes the two lines about a reply that could not be sent. It is
/// the caller's own rate-limited connection log, not `eprintln!`: a peer
/// that connects past the cap and resets at once makes one such line per
/// connection (2,934 for 3,000 connections measured), each a blocking write
/// on the runtime thread.
pub async fn reject_over_limit(
    stream: TcpStream,
    address: SocketAddr,
    tls_acceptor: &Option<TlsAcceptor>,
    tls_handshake_timeout: Duration,
    busy_reply: &[u8],
    log: fn(std::fmt::Arguments<'_>),
) {
    reject_over_limit_with(
        &REJECT_SLOTS,
        stream,
        address,
        tls_acceptor,
        tls_handshake_timeout,
        busy_reply,
        log,
    )
    .await;
}

/// How many rejected connections may be inside `reject_over_limit`'s reply
/// and drain at once. A rejected connection holds no slot of the
/// connection cap it was turned away by (a per-IP rejection returns the
/// global permit first, so a source cannot keep global slots by leaving
/// rejected connections open), which leaves the number lingering in their
/// drain, up to `BUSY_REPLY_DRAIN_WINDOW` each, bounded only by the accept
/// rate. This bounds it separately: past it a rejected connection gets a
/// best-effort non-blocking busy reply and is closed at once, with no
/// drain (so a client that had already sent its first frame may see a reset
/// rather than the reply).
///
/// The count is per process, not per source (node, discovery and proxy each
/// have their own, shared by the global-cap and the per-IP rejections): a
/// source that keeps this many rejected connections lingering (about 640 a
/// second at the 200 ms drain, if it never closes them) makes every other
/// connection being rejected at that moment take the no-drain path, and a
/// client that had already sent its first frame sees a reset instead of
/// `B`. Accepted connections are not affected, and neither is a TLS
/// listener, which sends no reply and takes no slot. Accepted: those
/// connections were being refused anyway, and a per-source share would only
/// move where the limit sits.
const MAX_CONCURRENT_REJECTS: usize = 128;
static REJECT_SLOTS: Semaphore = Semaphore::const_new(MAX_CONCURRENT_REJECTS);

async fn reject_over_limit_with(
    slots: &Semaphore,
    mut stream: TcpStream,
    address: SocketAddr,
    tls_acceptor: &Option<TlsAcceptor>,
    tls_handshake_timeout: Duration,
    busy_reply: &[u8],
    log: fn(std::fmt::Arguments<'_>),
) {
    if tls_acceptor.is_none() {
        let Ok(_slot) = slots.try_acquire() else {
            let _ = stream.try_write(busy_reply);
            return;
        };
        match timeout(tls_handshake_timeout, stream.write_all(busy_reply)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                log(format_args!(
                    "WARN failed to send busy response to {address}: {error}"
                ));
                return;
            }
            Err(_) => {
                log(format_args!(
                    "WARN sending busy response to {address} timed out"
                ));
                return;
            }
        }
        let _ = stream.shutdown().await;
        let drain = async {
            let mut sink = [0_u8; 1024];
            let mut discarded = 0;
            while discarded < BUSY_REPLY_DRAIN_LIMIT {
                match stream.read(&mut sink).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => discarded += n,
                }
            }
        };
        let _ = timeout(BUSY_REPLY_DRAIN_WINDOW, drain).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── bounded line reading and writing ──

    use std::time::Duration as StdDuration;
    use tokio::io::{BufReader, duplex};

    fn deadline_in(millis: u64) -> Instant {
        Instant::now() + StdDuration::from_millis(millis)
    }

    async fn line_from(bytes: &[u8], limit: usize) -> io::Result<Vec<u8>> {
        let mut reader = BufReader::new(bytes);
        let mut line = Vec::new();
        read_line_bounded(&mut reader, limit, deadline_in(5_000), &mut line).await?;
        Ok(line)
    }

    #[tokio::test]
    async fn a_line_is_returned_with_its_newline_and_the_rest_is_left_unread() {
        let mut reader = BufReader::new(&b"first\nsecond\n"[..]);
        let mut line = Vec::new();
        read_line_bounded(&mut reader, 64, deadline_in(5_000), &mut line)
            .await
            .unwrap();
        assert_eq!(line, b"first\n");
        read_line_bounded(&mut reader, 64, deadline_in(5_000), &mut line)
            .await
            .unwrap();
        assert_eq!(line, b"second\n", "the buffer is cleared first");
    }

    #[tokio::test]
    async fn a_line_split_across_reads_is_assembled() {
        let (mut client, server) = duplex(64);
        tokio::spawn(async move {
            client.write_all(b"spl").await.unwrap();
            tokio::time::sleep(StdDuration::from_millis(20)).await;
            client.write_all(b"it\nnext").await.unwrap();
        });
        let mut reader = BufReader::new(server);
        let mut line = Vec::new();
        read_line_bounded(&mut reader, 64, deadline_in(5_000), &mut line)
            .await
            .unwrap();
        assert_eq!(line, b"split\n");
    }

    #[tokio::test]
    async fn the_cap_counts_the_newline_and_a_line_at_the_cap_is_accepted() {
        assert_eq!(line_from(b"abcd\n", 5).await.unwrap(), b"abcd\n");
        let error = line_from(b"abcde\n", 5).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("size cap"), "{error}");
    }

    #[tokio::test]
    async fn an_unterminated_flood_stops_at_the_cap() {
        // 10 MiB with no newline: the error is the cap, reached long before
        // the flood is read, and `line` never holds more than the cap.
        let flood = vec![b'x'; 10 * 1024 * 1024];
        let mut reader = BufReader::new(&flood[..]);
        let mut line = Vec::new();
        let error = read_line_bounded(&mut reader, 64, deadline_in(5_000), &mut line)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(line.len() <= 64, "held {} bytes", line.len());
    }

    #[tokio::test]
    async fn closing_before_the_newline_is_an_unexpected_eof() {
        for partial in [&b""[..], &b"no newline"[..]] {
            let error = line_from(partial, 64).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "{partial:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_peer_times_out_at_the_deadline() {
        let (_client, server) = duplex(64);
        let mut reader = BufReader::new(server);
        let mut line = Vec::new();
        let started = Instant::now();
        let error = read_line_bounded(
            &mut reader,
            64,
            started + StdDuration::from_millis(200),
            &mut line,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), StdDuration::from_millis(200));
    }

    #[tokio::test(start_paused = true)]
    async fn a_trickling_peer_is_cut_off_at_the_one_deadline_not_re_armed_per_byte() {
        // One byte every 150 ms against a 200 ms deadline: a timeout
        // re-armed per read would let all four bytes through (600 ms).
        let (mut client, server) = duplex(64);
        tokio::spawn(async move {
            for byte in b"A 0\n" {
                client.write_all(&[*byte]).await.unwrap();
                tokio::time::sleep(StdDuration::from_millis(150)).await;
            }
        });
        let mut reader = BufReader::new(server);
        let mut line = Vec::new();
        let started = Instant::now();
        let error = read_line_bounded(
            &mut reader,
            64,
            started + StdDuration::from_millis(200),
            &mut line,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), StdDuration::from_millis(200));
    }

    #[tokio::test(start_paused = true)]
    async fn one_deadline_can_be_shared_across_several_lines() {
        let (mut client, server) = duplex(64);
        tokio::spawn(async move {
            client.write_all(b"a\n").await.unwrap();
            tokio::time::sleep(StdDuration::from_millis(150)).await;
            client.write_all(b"b\n").await.unwrap();
            tokio::time::sleep(StdDuration::from_millis(150)).await;
            client.write_all(b"c\n").await.unwrap();
        });
        let mut reader = BufReader::new(server);
        let mut line = Vec::new();
        let deadline = Instant::now() + StdDuration::from_millis(200);
        read_line_bounded(&mut reader, 64, deadline, &mut line)
            .await
            .unwrap();
        read_line_bounded(&mut reader, 64, deadline, &mut line)
            .await
            .unwrap();
        let error = read_line_bounded(&mut reader, 64, deadline, &mut line)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn a_carry_reader_keeps_what_it_read_past_the_newline() {
        let mut stream = &b"head\nbody-bytes"[..];
        let mut carry = BytesMut::new();
        let mut line = Vec::new();
        read_line_bounded(
            &mut CarryReader::new(&mut stream, &mut carry),
            64,
            deadline_in(5_000),
            &mut line,
        )
        .await
        .unwrap();
        assert_eq!(line, b"head\n");
        assert_eq!(&carry[..], b"body-bytes");
    }

    #[tokio::test]
    async fn a_carry_reader_reads_the_carried_bytes_before_the_stream() {
        let mut stream = &b"rest\n"[..];
        let mut carry = BytesMut::from(&b"already "[..]);
        let mut line = Vec::new();
        read_line_bounded(
            &mut CarryReader::new(&mut stream, &mut carry),
            64,
            deadline_in(5_000),
            &mut line,
        )
        .await
        .unwrap();
        assert_eq!(line, b"already rest\n");
        assert!(carry.is_empty());
    }

    #[tokio::test]
    async fn a_carry_reader_applies_the_same_cap() {
        let flood = vec![b'x'; 1024 * 1024];
        let mut stream = &flood[..];
        let mut carry = BytesMut::new();
        let mut line = Vec::new();
        let error = read_line_bounded(
            &mut CarryReader::new(&mut stream, &mut carry),
            64,
            deadline_in(5_000),
            &mut line,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_to_a_peer_that_never_reads_times_out() {
        // A 8-byte pipe nobody drains: the second half of the write parks.
        let (mut client, _server) = duplex(8);
        let started = Instant::now();
        let error = write_all_within(&mut client, &[0u8; 1024], StdDuration::from_millis(100))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), StdDuration::from_millis(100));
    }

    #[tokio::test]
    async fn a_write_is_flushed_before_it_counts_as_done() {
        // Issue #1279: a TLS writer can accept all the plaintext while
        // ciphertext is still buffered; only `flush` sends the rest. A
        // writer that, like that one, keeps what it was given until it is
        // flushed shows the bytes are out only after `write_all_within`
        // returns.
        struct Buffered {
            pending: Vec<u8>,
            sent: Vec<u8>,
        }
        impl AsyncWrite for Buffered {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.pending.extend_from_slice(buf);
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                let pending = std::mem::take(&mut self.pending);
                self.sent.extend_from_slice(&pending);
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        let mut writer = Buffered {
            pending: Vec::new(),
            sent: Vec::new(),
        };
        write_all_within(&mut writer, b"reply", StdDuration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(writer.sent, b"reply");
        assert!(writer.pending.is_empty());
    }

    #[tokio::test]
    async fn a_write_to_a_draining_peer_completes() {
        let (mut client, mut server) = duplex(64);
        write_all_within(&mut client, b"hello", StdDuration::from_secs(5))
            .await
            .unwrap();
        let mut received = [0u8; 5];
        server.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"hello");
    }

    fn socket(address: &str) -> SocketAddr {
        address.parse().unwrap()
    }

    #[test]
    fn a_loopback_listener_without_a_secret_is_not_exposed() {
        assert!(!exposed_without_secret(socket("127.0.0.1:8356"), false));
        assert!(!exposed_without_secret(socket("[::1]:8356"), false));
        // Anywhere in 127.0.0.0/8, and the IPv4-mapped spelling a
        // dual-stack socket reports.
        assert!(!exposed_without_secret(socket("127.1.2.3:8356"), false));
        assert!(!exposed_without_secret(
            socket("[::ffff:127.0.0.1]:8356"),
            false
        ));
    }

    #[test]
    fn an_all_interfaces_listener_without_a_secret_is_exposed() {
        assert!(exposed_without_secret(socket("0.0.0.0:8356"), false));
        assert!(exposed_without_secret(socket("[::]:8356"), false));
    }

    #[test]
    fn any_specific_non_loopback_address_without_a_secret_is_exposed() {
        // Private and public alike: the check is reachability from off the
        // machine, not whether the address is routable on the internet.
        assert!(exposed_without_secret(socket("10.0.3.7:8356"), false));
        assert!(exposed_without_secret(socket("192.168.1.5:8356"), false));
        assert!(exposed_without_secret(socket("203.0.113.9:8356"), false));
        assert!(exposed_without_secret(socket("[fd00::1]:8356"), false));
    }

    #[test]
    fn a_secret_silences_the_warning_on_every_address() {
        for address in ["127.0.0.1:1", "0.0.0.0:1", "10.0.3.7:1", "[::]:1"] {
            assert!(!exposed_without_secret(socket(address), true), "{address}");
        }
    }

    #[tokio::test]
    async fn a_hostname_is_judged_by_the_address_it_bound() {
        let listener = tokio::net::TcpListener::bind(("localhost", 0))
            .await
            .unwrap();
        let local = listener.local_addr().unwrap();
        assert!(local.ip().is_loopback(), "{local}");
        assert!(!exposed_without_secret(local, false));
    }

    #[test]
    fn constant_time_eq_matches_identical_byte_strings() {
        assert!(constant_time_eq(b"same-secret", b"same-secret"));
    }

    #[test]
    fn constant_time_eq_rejects_different_content_of_the_same_length() {
        assert!(!constant_time_eq(b"secret-one", b"secret-two"));
    }

    #[test]
    fn constant_time_eq_rejects_different_lengths() {
        assert!(!constant_time_eq(b"short", b"a much longer value"));
    }

    #[test]
    fn fd_exhaustion_is_detected_for_emfile_and_enfile() {
        assert!(is_fd_exhaustion(&io::Error::from_raw_os_error(24))); // EMFILE
        assert!(is_fd_exhaustion(&io::Error::from_raw_os_error(23))); // ENFILE
    }

    #[test]
    fn fd_exhaustion_is_not_reported_for_other_accept_errors() {
        assert!(!is_fd_exhaustion(&io::Error::from(
            io::ErrorKind::ConnectionAborted
        )));
    }

    #[test]
    fn server_name_from_addr_strips_brackets_from_a_bracketed_ipv6_host() {
        let name = server_name_from_addr("[::1]:8356").unwrap();
        assert_eq!(name, ServerName::try_from("::1").unwrap());
    }

    #[test]
    fn server_name_from_addr_takes_the_bare_ipv6_host_an_older_discovery_wrote() {
        let name = server_name_from_addr("::1:8356").unwrap();
        assert_eq!(name, ServerName::try_from("::1").unwrap());
        let name = server_name_from_addr("2001:db8::1:8356").unwrap();
        assert_eq!(name, ServerName::try_from("2001:db8::1").unwrap());
    }

    /// A roster address with an IPv6 host is dialed whether discovery wrote
    /// it in brackets (`[::1]:p`) or bare, as an older discovery did
    /// (`::1:p`): nodes and proxies keep reaching each other while the
    /// discovery servers are upgraded. Skipped without an IPv6 loopback.
    #[tokio::test]
    async fn connect_client_stream_dials_a_bracketed_or_a_bare_ipv6_address() {
        let Ok(listener) = tokio::net::TcpListener::bind("[::1]:0").await else {
            eprintln!("skipped: no IPv6 loopback");
            return;
        };
        let port = listener.local_addr().unwrap().port();
        let accepter = tokio::spawn(async move {
            loop {
                let _ = listener.accept().await;
            }
        });
        for address in [format!("[::1]:{port}"), format!("::1:{port}")] {
            let dialed = connect_client_stream(
                &address,
                None,
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
            .await;
            assert!(dialed.is_ok(), "{address}: {:?}", dialed.err());
        }
        accepter.abort();
    }

    #[test]
    fn server_name_from_addr_drops_the_scope_id_of_a_link_local_host() {
        let name = server_name_from_addr("[fe80::1%2]:8356").unwrap();
        assert_eq!(name, ServerName::try_from("fe80::1").unwrap());
    }

    #[test]
    fn server_name_from_addr_still_handles_a_plain_ipv4_host() {
        let name = server_name_from_addr("127.0.0.1:8356").unwrap();
        assert_eq!(name, ServerName::try_from("127.0.0.1").unwrap());
    }

    #[test]
    fn server_name_from_addr_still_handles_a_dns_name() {
        let name = server_name_from_addr("node-a.example.com:8356").unwrap();
        assert_eq!(name, ServerName::try_from("node-a.example.com").unwrap());
    }

    #[test]
    fn try_acquire_per_ip_admits_up_to_the_cap_then_rejects() {
        let counts: PerIpConnections = Arc::new(Mutex::new(HashMap::new()));
        let ip: IpAddr = "127.0.0.1".parse().unwrap();

        let _first = try_acquire_per_ip(&counts, ip, 2).expect("first fits");
        let _second = try_acquire_per_ip(&counts, ip, 2).expect("second fits");
        assert!(try_acquire_per_ip(&counts, ip, 2).is_none());
    }

    #[test]
    fn per_ip_connection_guard_releases_its_slot_on_drop() {
        let counts: PerIpConnections = Arc::new(Mutex::new(HashMap::new()));
        let ip: IpAddr = "127.0.0.1".parse().unwrap();

        let guard = try_acquire_per_ip(&counts, ip, 1).expect("fits");
        assert!(try_acquire_per_ip(&counts, ip, 1).is_none());

        drop(guard);
        assert!(try_acquire_per_ip(&counts, ip, 1).is_some());
    }

    #[test]
    fn per_ip_key_collapses_an_ipv6_address_to_its_64_prefix() {
        let key = |text: &str| per_ip_key(text.parse().unwrap());

        // IPv4 is itself.
        assert_eq!(key("203.0.113.9"), "203.0.113.9".parse::<IpAddr>().unwrap());
        // Same /64, different interface identifiers: one key.
        assert_eq!(
            key("2001:db8:1:2::1"),
            key("2001:db8:1:2:ffff:ffff:ffff:ffff")
        );
        assert_eq!(
            key("2001:db8:1:2::1"),
            "2001:db8:1:2::".parse::<IpAddr>().unwrap()
        );
        // A neighbouring /64 is a different source.
        assert_ne!(key("2001:db8:1:2::1"), key("2001:db8:1:3::1"));
        // IPv4-mapped IPv6 is the IPv4 address it carries.
        assert_eq!(key("::ffff:203.0.113.9"), key("203.0.113.9"));
    }

    #[test]
    fn one_ipv6_64_prefix_shares_one_per_ip_cap() {
        let counts: PerIpConnections = Arc::new(Mutex::new(HashMap::new()));
        let in_prefix =
            |last: u16| -> IpAddr { format!("2001:db8:1:2::{last:x}").parse().unwrap() };

        let first = try_acquire_per_ip(&counts, in_prefix(1), 2).expect("first fits");
        let _second = try_acquire_per_ip(&counts, in_prefix(2), 2).expect("second fits");
        // A third distinct address in the same /64 is over the cap.
        assert!(try_acquire_per_ip(&counts, in_prefix(3), 2).is_none());
        // Another /64 is unaffected.
        let other: IpAddr = "2001:db8:1:3::1".parse().unwrap();
        assert!(try_acquire_per_ip(&counts, other, 2).is_some());

        // Release goes back to the shared prefix entry, not a per-address one.
        drop(first);
        let _third = try_acquire_per_ip(&counts, in_prefix(3), 2).expect("freed slot is reusable");
        assert!(try_acquire_per_ip(&counts, in_prefix(4), 2).is_none());
    }

    #[test]
    fn an_ipv4_mapped_peer_shares_the_cap_with_its_plain_ipv4_form() {
        let counts: PerIpConnections = Arc::new(Mutex::new(HashMap::new()));
        let plain: IpAddr = "203.0.113.9".parse().unwrap();
        let mapped: IpAddr = "::ffff:203.0.113.9".parse().unwrap();

        let _held = try_acquire_per_ip(&counts, plain, 1).expect("fits");
        assert!(try_acquire_per_ip(&counts, mapped, 1).is_none());
    }

    #[test]
    fn releasing_the_last_slot_removes_the_prefix_entry() {
        let counts: PerIpConnections = Arc::new(Mutex::new(HashMap::new()));
        let ip: IpAddr = "2001:db8:1:2::7".parse().unwrap();

        drop(try_acquire_per_ip(&counts, ip, 4).expect("fits"));
        assert!(counts.lock().unwrap().is_empty());
    }

    // ── connection log rate limit ──

    #[test]
    fn a_log_limiter_admits_its_budget_then_counts_the_rest_until_the_window_rolls() {
        let limiter = LogLimiter::new(3, Duration::from_secs(1));
        let start = Instant::now();

        assert_eq!(limiter.admit_at(start), Some(0));
        assert_eq!(limiter.admit_at(start), Some(0));
        assert_eq!(
            limiter.admit_at(start + Duration::from_millis(999)),
            Some(0)
        );
        assert_eq!(limiter.admit_at(start + Duration::from_millis(999)), None);
        assert_eq!(limiter.admit_at(start + Duration::from_millis(999)), None);

        // The next window admits again and reports the two dropped lines once.
        let next = start + Duration::from_secs(1);
        assert_eq!(limiter.admit_at(next), Some(2));
        assert_eq!(limiter.admit_at(next), Some(0));
    }

    #[test]
    fn a_log_limiter_carries_a_suppressed_count_across_quiet_windows() {
        let limiter = LogLimiter::new(1, Duration::from_secs(1));
        let start = Instant::now();
        assert_eq!(limiter.admit_at(start), Some(0));
        assert_eq!(limiter.admit_at(start), None);

        // Nothing is logged for a while; the drop is still reported with
        // the first line that is.
        assert_eq!(limiter.admit_at(start + Duration::from_secs(30)), Some(1));
        assert_eq!(limiter.admit_at(start + Duration::from_secs(60)), Some(0));
    }

    // ── TLS loaders ──

    fn pem_file(name: &str, contents: &str) -> String {
        let path = std::env::temp_dir().join(format!(
            "nanocached-infra-{}-{name}.pem",
            std::process::id()
        ));
        std::fs::write(&path, contents).unwrap();
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn a_tls_ca_file_with_no_certificate_is_refused_not_turned_into_an_empty_trust_store() {
        let rcgen::CertifiedKey { signing_key, .. } =
            rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        for (name, contents) in [
            ("empty", String::new()),
            ("junk", "this is not a certificate\n".to_string()),
            ("key-only", signing_key.serialize_pem()),
        ] {
            let path = pem_file(name, &contents);
            let error = match load_tls_connector(&path) {
                Ok(_) => panic!("{name}: a file with no certificate must be refused"),
                Err(error) => error,
            };
            std::fs::remove_file(&path).unwrap();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{name}");
            assert!(
                error
                    .to_string()
                    .starts_with(&format!("no certificate found in {path}")),
                "{name}: {error}"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_handshake_between_the_loaded_acceptor_and_connector_uses_a_post_quantum_key_exchange()
     {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_path = pem_file("pq-cert", &cert.pem());
        let key_path = pem_file("pq-key", &signing_key.serialize_pem());
        let acceptor = load_tls_acceptor(&cert_path, &key_path).unwrap();
        let connector = load_tls_connector(&cert_path).unwrap();
        std::fs::remove_file(&cert_path).unwrap();
        std::fs::remove_file(&key_path).unwrap();

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let server_name = ServerName::try_from("localhost").unwrap();
        let (client, server) = tokio::join!(
            connector.connect(server_name, client_io),
            acceptor.accept(server_io)
        );
        let (client, server) = (client.unwrap(), server.unwrap());

        for group in [
            client.get_ref().1.negotiated_key_exchange_group(),
            server.get_ref().1.negotiated_key_exchange_group(),
        ] {
            assert_eq!(
                group.map(|group| group.name()),
                Some(rustls::NamedGroup::X25519MLKEM768)
            );
        }
    }

    #[test]
    fn a_tls_ca_file_with_a_certificate_still_loads() {
        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let path = pem_file("cert", &cert.pem());
        let loaded = load_tls_connector(&path);
        std::fs::remove_file(&path).unwrap();
        assert!(loaded.is_ok(), "a CA certificate loads");
    }

    #[test]
    fn an_env_secret_that_is_unset_or_empty_means_no_secret() {
        assert_eq!(
            env_secret_value("X", Err(std::env::VarError::NotPresent)),
            Ok(None)
        );
        assert_eq!(env_secret_value("X", Ok(String::new())), Ok(None));
        assert_eq!(
            env_secret_value("X", Ok("s3cret".to_string())),
            Ok(Some("s3cret".to_string()))
        );
    }

    #[cfg(unix)]
    #[test]
    fn an_env_secret_that_is_not_utf8_is_an_error_not_an_unset_variable() {
        use std::os::unix::ffi::OsStringExt;
        let raw = std::ffi::OsString::from_vec(vec![0xff, 0xfe]);
        let error = env_secret_value(
            "NANOCACHED_AUTH_SECRET",
            Err(std::env::VarError::NotUnicode(raw)),
        )
        .unwrap_err();
        assert!(
            error.starts_with("NANOCACHED_AUTH_SECRET is set but is not valid UTF-8"),
            "{error}"
        );
        assert!(error.contains("rather than treated as unset"), "{error}");
    }

    #[test]
    fn check_host_port_accepts_host_port_and_rejects_what_a_connect_cannot_use() {
        for good in [
            "127.0.0.1:8357",
            "discovery.internal:8357",
            "[::1]:8357",
            "[fe80::1]:1",
            // A link-local host with its scope id: the connect parses it
            // as a `SocketAddrV6`.
            "[fe80::1%2]:8357",
            "localhost:65535",
        ] {
            assert_eq!(check_host_port(good), Ok(()), "{good}");
        }
        for (bad, why) in [
            ("127.0.0.1", "no port"),
            ("discovery.internal", "no port"),
            ("127.0.0.1:", "the port is not a number from 1 to 65535"),
            ("127.0.0.1:x", "the port is not a number from 1 to 65535"),
            (
                "127.0.0.1:65536",
                "the port is not a number from 1 to 65535",
            ),
            ("127.0.0.1:0", "port 0"),
            (":8357", "no host"),
            (
                "::1:8357",
                "an IPv6 host must be in brackets, as in [::1]:8357",
            ),
            (
                "[::1:8357",
                "an IPv6 host must be in brackets, as in [::1]:8357",
            ),
            (
                "[not:an:ip]:8357",
                "an IPv6 host must be in brackets, as in [::1]:8357",
            ),
            // Neither the connect's parse nor the resolver takes a named
            // zone or an empty one.
            (
                "[fe80::1%eth0]:8357",
                "an IPv6 scope id must be a number, as in [fe80::1%2]:8357",
            ),
            (
                "[fe80::1%]:8357",
                "an IPv6 scope id must be a number, as in [fe80::1%2]:8357",
            ),
        ] {
            assert_eq!(
                check_host_port(bad),
                Err(format!("{bad:?} is not a host:port address: {why}")),
                "{bad}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_command_line_argument_that_is_not_utf8_is_a_usage_error_not_a_panic() {
        use std::os::unix::ffi::OsStringExt;
        let raw = vec![
            std::ffi::OsString::from("--tls-cert"),
            std::ffi::OsString::from_vec(b"/tmp/\xff".to_vec()),
        ];
        assert_eq!(
            utf8_args(raw.into_iter()),
            Err("command-line argument is not valid UTF-8: /tmp/\u{fffd}".to_string())
        );
        assert_eq!(
            utf8_args(["--port", "1"].map(std::ffi::OsString::from).into_iter()),
            Ok(vec!["--port".to_string(), "1".to_string()])
        );
    }

    #[tokio::test]
    async fn rejections_past_the_reject_slots_are_closed_at_once_without_a_drain() {
        // Issue #1720: a rejected connection holds no connection-cap
        // permit, so the number inside the reply and drain is bounded here
        // instead. One slot, held by a rejected peer that never closes
        // (inside its drain window): the next rejection must get its busy
        // reply and be closed at once, not queue behind the first.
        async fn pair() -> (TcpStream, TcpStream) {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (server, _) = listener.accept().await.unwrap();
            (client, server)
        }
        fn quiet(_: std::fmt::Arguments<'_>) {}
        let slots = Arc::new(Semaphore::new(1));
        let address: SocketAddr = "127.0.0.1:1".parse().unwrap();

        let (mut first_client, first_server) = pair().await;
        let first = tokio::spawn({
            let slots = Arc::clone(&slots);
            async move {
                reject_over_limit_with(
                    &slots,
                    first_server,
                    address,
                    &None,
                    Duration::from_secs(5),
                    b"B\n",
                    quiet,
                )
                .await;
            }
        });
        let mut reply = [0_u8; 2];
        first_client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"B\n");
        // The first rejection is now in its drain; it holds the slot.
        assert_eq!(slots.available_permits(), 0);

        let (mut second_client, second_server) = pair().await;
        let started = std::time::Instant::now();
        reject_over_limit_with(
            &slots,
            second_server,
            address,
            &None,
            Duration::from_secs(5),
            b"B\n",
            quiet,
        )
        .await;
        assert!(
            started.elapsed() < BUSY_REPLY_DRAIN_WINDOW / 2,
            "the over-slot rejection waited {:?}",
            started.elapsed()
        );
        let mut second_reply = Vec::new();
        second_client.read_to_end(&mut second_reply).await.unwrap();
        assert_eq!(second_reply, b"B\n");
        assert!(!first.is_finished(), "the first drain should still run");

        // The slot comes back once the first rejection finishes.
        drop(first_client);
        first.await.unwrap();
        assert_eq!(slots.available_permits(), 1);
    }
}
