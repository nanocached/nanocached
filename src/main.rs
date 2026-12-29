#[macro_use]
mod trace;
mod cache;
mod command;
mod hash_ring;
mod key;
mod response;
mod server;
#[cfg(test)]
mod sim;

use bytes::Bytes;
use nanocached::infra::{self, load_tls_acceptor, load_tls_connector};
use nanocached::{eprintln_unless_stderr_is_closed, println_unless_stdout_is_closed};
use server::HeartbeatConfig;
use std::process::ExitCode;
use std::time::Duration;

const DEFAULT_HEARTBEAT_INTERVAL_SECS: u64 = 5;
const AUTH_SECRET_ENV_VAR: &str = "NANOCACHED_AUTH_SECRET";
/// Floor on `--max-memory`. `Cache::insert` (src/cache.rs) never evicts
/// the entry it just inserted — its eviction loop stops once only that
/// one entry is left, even if the entry alone still exceeds the budget —
/// so a budget at or below `cache::ENTRY_OVERHEAD_BYTES` (its own
/// per-entry bookkeeping estimate, before counting a single byte of key
/// or value) can never actually be satisfied: every write would evict
/// every other entry, degrading the cache into a single-entry, thrash-
/// on-every-write store forever. Set well above that floor, not just
/// past it, so the minimum leaves room for an actually useful number of
/// entries rather than merely avoiding the degenerate case.
const MIN_MAX_MEMORY_BYTES: usize = 1024 * 1024;

/// Largest `--drain-timeout` accepted, in seconds (7 days). The drain
/// computes `Instant::now() + budget`, which panics when the sum overflows
/// the platform's `Instant` — so an unbounded `u64` (`--drain-timeout
/// 18446744073709551615`) made the first SIGTERM panic instead of
/// shutting down. The budget is meant to fit an orchestrator's stop grace
/// (seconds to minutes), so this is far above anything useful while
/// staying representable everywhere.
const MAX_DRAIN_TIMEOUT_SECS: u64 = 7 * 24 * 60 * 60;

/// Floor on each `--namespace-budget` (issue #355). The same degenerate
/// case as `MIN_MAX_MEMORY_BYTES` guards against exists per namespace:
/// `Cache::enforce_namespace_budget` never evicts below one entry, so a
/// budget at or under `cache::ENTRY_OVERHEAD_BYTES` can never be
/// satisfied and the namespace thrashes its own LRU tail on every write.
/// Unlike the global cap, per-namespace caps are legitimately small
/// (a framework named cache may hold a handful of entries), so the floor
/// is only ten minimal entries' bookkeeping — enough to rule out the
/// can-never-fit range without banning small-but-real budgets.
const MIN_NAMESPACE_BUDGET_BYTES: usize = 10 * cache::ENTRY_OVERHEAD_BYTES;

/// The most a flag that sizes a `tokio::sync::Semaphore` may ask for:
/// `Semaphore::new` panics above `Semaphore::MAX_PERMITS`, and a flag
/// value is not a reason to crash at startup after "listening" was
/// printed.
const MAX_SEMAPHORE_PERMITS: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// Reads the shared auth secret from the environment rather than a CLI
/// flag, since CLI arguments are visible to anyone who can list processes
/// (e.g. `ps`) on the host. An unset or empty value means auth is not
/// required, matching Redis's own `requirepass`-unset default; a value
/// that is not valid UTF-8 is a startup error (`infra::read_env_secret`).
fn read_auth_secret() -> Result<Option<Bytes>, String> {
    infra::read_env_secret(AUTH_SECRET_ENV_VAR).map(|secret| secret.map(Bytes::from))
}

struct Args {
    host: String,
    port: u16,
    discovery: Option<String>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    tls_ca: Option<String>,
    max_memory: usize,
    /// Issue #124: port for the /metrics + /healthz + /readyz endpoint
    /// (same host as `--host`); `None` = no endpoint.
    metrics_port: Option<u16>,
    /// Issue #124: SIGTERM drain budget for a clustered node — hand
    /// entries to their post-leave owners, leave membership, exit. 0
    /// skips the handoff (fast restarts; replicas cover at R >= 2).
    drain_timeout: std::time::Duration,
    /// Issue #126: `--max-connections`. Previously the compile-time
    /// `MAX_CONNECTIONS` constant.
    max_connections: usize,
    /// `--max-in-flight-bytes`: the node-wide budget for reply and
    /// receive buffers (`server::DEFAULT_MAX_IN_FLIGHT_BYTES`).
    max_in_flight_bytes: usize,
    /// Issue #127: `--namespace-budget <name>=<bytes>`, repeatable — a
    /// per-namespace memory cap. Kept in flag order; `parse_args_from`
    /// rejects a duplicate name outright rather than silently letting
    /// the last one win.
    namespace_budgets: Vec<(Bytes, usize)>,
    /// Issue #126: `--max-connections-per-ip`. `None` until the flag is
    /// seen; resolved by `parse_args_from` after the loop to
    /// `min(default, max_connections)` — keeping the raw `Option` until
    /// then is what lets an explicit value be validated against
    /// `--max-connections` regardless of flag order, while an implicit
    /// default silently shrinks to fit a lowered total instead of
    /// failing.
    max_connections_per_ip: Option<usize>,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8356,
            discovery: None,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            max_memory: server::MAX_CACHE_MEMORY_BYTES,
            metrics_port: None,
            drain_timeout: std::time::Duration::from_secs(25),
            max_connections: server::DEFAULT_MAX_CONNECTIONS,
            max_in_flight_bytes: server::DEFAULT_MAX_IN_FLIGHT_BYTES,
            max_connections_per_ip: None,
            namespace_budgets: Vec::new(),
        }
    }
}

/// Distinguishes `-h`/`--help` (a normal request, printed to stdout with
/// exit code 0) from an actual parsing error (printed to stderr with exit
/// code 1) — both previously took the same `Err` path, so `--help` looked
/// like a failure to shell scripts and CLI conventions alike.
#[derive(Debug)]
enum ArgsError {
    Help(String),
    Invalid(String),
}

impl From<String> for ArgsError {
    fn from(message: String) -> Self {
        ArgsError::Invalid(message)
    }
}

fn parse_args() -> Result<Args, ArgsError> {
    parse_args_from(infra::command_line_args()?.into_iter())
}

/// Does the actual parsing, taking the raw flags/values as an iterator
/// rather than reading `std::env::args()` directly — so tests can drive
/// it with an in-memory list instead of the real process argv (which is
/// both global, mutable, and process-wide, none of which unit tests
/// should touch).
fn parse_args_from(mut raw: impl Iterator<Item = String>) -> Result<Args, ArgsError> {
    let mut args = Args::default();

    while let Some(flag) = raw.next() {
        let mut value = || raw.next().ok_or_else(|| format!("{flag} requires a value"));

        match flag.as_str() {
            "--host" => args.host = value()?,
            "--port" => {
                let raw_port = value()?;
                args.port = raw_port
                    .parse()
                    .map_err(|_| format!("invalid value for --port: {raw_port}"))?;
            }
            "--discovery" => args.discovery = Some(value()?),
            "--tls-cert" => args.tls_cert = Some(value()?),
            "--tls-key" => args.tls_key = Some(value()?),
            "--tls-ca" => args.tls_ca = Some(value()?),
            "--metrics-port" => {
                args.metrics_port = Some(value()?.parse().map_err(|_| {
                    "--metrics-port must be a number between 0 and 65535".to_string()
                })?);
            }
            "--drain-timeout" => {
                let secs: u64 = value()?
                    .parse()
                    .map_err(|_| "--drain-timeout must be a number of seconds".to_string())?;
                if secs > MAX_DRAIN_TIMEOUT_SECS {
                    return Err(format!(
                        "--drain-timeout must be at most {MAX_DRAIN_TIMEOUT_SECS} seconds \
                         (7 days); {secs} is far beyond any orchestrator's stop grace"
                    )
                    .into());
                }
                args.drain_timeout = std::time::Duration::from_secs(secs);
            }
            "--max-memory" => {
                let raw_max_memory = value()?;
                let max_memory: usize = raw_max_memory
                    .parse()
                    .map_err(|_| format!("invalid value for --max-memory: {raw_max_memory}"))?;

                if max_memory < MIN_MAX_MEMORY_BYTES {
                    return Err(format!(
                        "--max-memory must be at least {MIN_MAX_MEMORY_BYTES} bytes \
                         ({} MiB); {raw_max_memory} is too small for the cache to ever \
                         hold more than a single entry",
                        MIN_MAX_MEMORY_BYTES / (1024 * 1024)
                    )
                    .into());
                }

                args.max_memory = max_memory;
            }
            "--max-connections" => {
                let raw = value()?;
                let max_connections: usize = raw
                    .parse()
                    .map_err(|_| format!("invalid value for --max-connections: {raw}"))?;
                if max_connections == 0 {
                    return Err("--max-connections must be at least 1".to_string().into());
                }
                if max_connections > MAX_SEMAPHORE_PERMITS {
                    return Err(format!(
                        "--max-connections must be at most {MAX_SEMAPHORE_PERMITS}"
                    )
                    .into());
                }
                args.max_connections = max_connections;
            }
            "--max-connections-per-ip" => {
                let raw = value()?;
                let per_ip: usize = raw
                    .parse()
                    .map_err(|_| format!("invalid value for --max-connections-per-ip: {raw}"))?;
                if per_ip == 0 {
                    return Err("--max-connections-per-ip must be at least 1"
                        .to_string()
                        .into());
                }
                args.max_connections_per_ip = Some(per_ip);
            }
            "--max-in-flight-bytes" => {
                let raw = value()?;
                let bytes: usize = raw
                    .parse()
                    .map_err(|_| format!("invalid value for --max-in-flight-bytes: {raw}"))?;
                if bytes < server::MIN_MAX_IN_FLIGHT_BYTES {
                    return Err(format!(
                        "--max-in-flight-bytes must be at least {} bytes (one request-sized \
                         frame); {raw} would serialise every large request instead of \
                         bounding memory",
                        server::MIN_MAX_IN_FLIGHT_BYTES
                    )
                    .into());
                }
                if bytes > MAX_SEMAPHORE_PERMITS {
                    return Err(format!(
                        "--max-in-flight-bytes must be at most {MAX_SEMAPHORE_PERMITS}; {raw} \
                         is more than the budget can count"
                    )
                    .into());
                }
                args.max_in_flight_bytes = bytes;
            }
            "--namespace-budget" => {
                let raw = value()?;
                // Split on the FIRST '=': the namespace name may not
                // contain '=' when set via this flag (namespaces are
                // binary-safe on the wire; the flag covers the printable
                // names the framework adapters actually produce). An
                // empty name is the default namespace.
                let Some((name, bytes)) = raw.split_once('=') else {
                    return Err(format!(
                        "--namespace-budget must look like <namespace>=<bytes>, got: {raw}"
                    )
                    .into());
                };
                let budget: usize = bytes.parse().map_err(|_| {
                    format!("invalid byte count in --namespace-budget {raw}: {bytes}")
                })?;
                if budget < MIN_NAMESPACE_BUDGET_BYTES {
                    return Err(format!(
                        "--namespace-budget {name}={budget} is below the minimum of \
                         {MIN_NAMESPACE_BUDGET_BYTES} bytes; a budget that small would \
                         evict the namespace down to a single entry on every write \
                         (each entry costs ~{} bytes of bookkeeping before its key and \
                         value); raise it, or omit the flag to leave the namespace uncapped",
                        cache::ENTRY_OVERHEAD_BYTES
                    )
                    .into());
                }
                let name = Bytes::copy_from_slice(name.as_bytes());
                if args
                    .namespace_budgets
                    .iter()
                    .any(|(existing, _)| *existing == name)
                {
                    return Err(format!(
                        "--namespace-budget given twice for the same namespace: {raw}"
                    )
                    .into());
                }
                args.namespace_budgets.push((name, budget));
            }
            "-h" | "--help" => return Err(ArgsError::Help(usage())),
            other => {
                return Err(ArgsError::Invalid(format!(
                    "unknown flag: {other}\n\n{}",
                    usage()
                )));
            }
        }
    }

    if args.tls_cert.is_some() != args.tls_key.is_some() {
        return Err(ArgsError::Invalid(
            "--tls-cert and --tls-key must be set together".to_string(),
        ));
    }

    // The node registers `args.port` with discovery as the address clients
    // dial, and discovery refuses port 0. `--port 0` makes the kernel pick
    // a port the registration would not carry, so the node would serve but
    // never join, with nothing but a retrying log line to say why.
    if let Some(list) = &args.discovery {
        for address in list.split(',').map(str::trim).filter(|a| !a.is_empty()) {
            infra::check_host_port(address)
                .map_err(|why| ArgsError::Invalid(format!("invalid --discovery address {why}")))?;
        }
    }

    if args.port == 0 && args.discovery.is_some() {
        return Err(ArgsError::Invalid(
            "--port 0 cannot be used with --discovery: the node must register the port it \
             listens on"
                .to_string(),
        ));
    }

    // Issue #126: an explicit per-IP cap above the total is a
    // misconfiguration (it could never bind); the implicit default
    // instead shrinks to fit a lowered total. Checked here, after the
    // loop, so the two flags may appear in either order.
    if let Some(per_ip) = args.max_connections_per_ip
        && per_ip > args.max_connections
    {
        return Err(ArgsError::Invalid(format!(
            "--max-connections-per-ip ({per_ip}) must not exceed --max-connections ({})",
            args.max_connections
        )));
    }

    Ok(args)
}

fn usage() -> String {
    format!(
        "\
Usage: nanocached-node [options]

  --host <addr>               bind address (default 127.0.0.1)
  --port <port>                bind port (default 8356)
  --discovery <addrs>         register with the discovery server(s) at
                               <addrs>, a comma-separated list (see
                               nanocached-discovery). The first address is
                               the primary, the only one asked to
                               orchestrate a join — every node
                               in a cluster must list the same addresses
                               in the same order. Omit to run standalone
                               Cannot be combined with --port 0: the
                               node registers the port it listens on
  --tls-cert <path>           PEM certificate chain; requires TLS on every
                               accepted connection (no plaintext fallback)
  --tls-key <path>            PEM private key matching --tls-cert
  --drain-timeout <secs>      on SIGTERM, hand this node's entries to their
                               post-leave owners and leave the cluster before
                               exiting, within this budget (default 25; 0 =
                               skip the handoff — fast restarts, replicas
                               cover at R >= 2). Must fit the orchestrator's
                               stop grace (ECS stopTimeout etc.); at most
                               604800 (7 days)
  --metrics-port <port>       serve GET /metrics (Prometheus text format),
                               /healthz and /readyz on this port at --host;
                               omitted = no operations endpoint. Keep it
                               internal: the endpoint is unauthenticated
  --tls-ca <path>             PEM CA certificate(s) to trust when
                               connecting to a TLS-secured discovery server
                               for heartbeats (see --discovery)
  --max-memory <bytes>        cache memory budget in bytes, approximately
                               the sum of stored key+value bytes plus a
                               small per-entry accounting overhead
                               (default {} — 256 MiB, minimum {} — {} MiB);
                               least-recently-used entries are evicted
                               first once over budget. The cache only:
                               give the process this plus
                               --max-in-flight-bytes plus headroom
  --max-in-flight-bytes <bytes> what client connections may hold outside
                               the cache, node-wide: replies being
                               written, requests still arriving, and
                               256 bytes per key of a multi-key frame
                               (288 for o; m, o, y) until it is answered
                               (default {} — 256 MiB, minimum {} — 1 MiB).
                               A connection that cannot get its share
                               in time is closed, like a stalled one.
                               Unfinished uploads pin about 2 MiB per
                               connection; one source IP may pin 1/4 of
                               the budget with them (plus one request),
                               so the rest stays free for the others
  --max-connections <n>       accepted client connections at once
                               (default {}); over the cap new
                               connections get a Busy reply
  --max-connections-per-ip <n> connections one source IP may hold
                               (default {}, never above
                               --max-connections). Behind NAT or on
                               Kubernetes many clients share one source
                               IP, making this — not the total — the
                               effective fleet ceiling
  --namespace-budget <ns>=<b> cap namespace <ns> at <b> bytes
                               (repeatable, one namespace each; empty
                               <ns> = the default namespace; minimum
                               {} bytes). A
                               namespace over its cap evicts from
                               itself, oldest first, so one churny
                               namespace can't evict every other; the
                               global --max-memory bound still applies
                               on top. Uncapped namespaces share
                               whatever the capped ones don't use",
        server::MAX_CACHE_MEMORY_BYTES,
        MIN_MAX_MEMORY_BYTES,
        MIN_MAX_MEMORY_BYTES / (1024 * 1024),
        server::DEFAULT_MAX_IN_FLIGHT_BYTES,
        server::MIN_MAX_IN_FLIGHT_BYTES,
        server::DEFAULT_MAX_CONNECTIONS,
        server::DEFAULT_MAX_CONNECTIONS_PER_IP,
        MIN_NAMESPACE_BUDGET_BYTES,
    )
}

/// Issue #126: the resolved `--max-connections`/`--max-connections-per-ip`
/// pair. An unset per-IP cap follows a lowered total down (a
/// 100-connection node shouldn't keep a 256 per-IP default that could
/// never bind); an explicit value was already validated by
/// `parse_args_from` to not exceed the total.
fn connection_limits(args: &Args) -> server::ConnectionLimits {
    server::ConnectionLimits {
        max_connections: args.max_connections,
        max_connections_per_ip: args
            .max_connections_per_ip
            .unwrap_or_else(|| server::DEFAULT_MAX_CONNECTIONS_PER_IP.min(args.max_connections)),
        max_in_flight_bytes: args.max_in_flight_bytes,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(args) => args,
        Err(ArgsError::Help(message)) => {
            println_unless_stdout_is_closed!("{message}");
            return ExitCode::SUCCESS;
        }
        Err(ArgsError::Invalid(message)) => {
            eprintln_unless_stderr_is_closed!("{message}");
            return ExitCode::FAILURE;
        }
    };

    let tls_acceptor = match (&args.tls_cert, &args.tls_key) {
        (Some(cert), Some(key)) => match load_tls_acceptor(cert, key) {
            Ok(acceptor) => Some(acceptor),
            Err(err) => {
                eprintln_unless_stderr_is_closed!("nanocached-node: {err}");
                return ExitCode::FAILURE;
            }
        },
        _ => None,
    };

    let tls_connector = match &args.tls_ca {
        Some(ca) => match load_tls_connector(ca) {
            Ok(connector) => Some(connector),
            Err(err) => {
                eprintln_unless_stderr_is_closed!("nanocached-node: {err}");
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };

    // Inbound (`--tls-cert`/`--tls-key`: clients, discovery's `M`/`X`,
    // peers' handoffs) and outbound (`--tls-ca`: this node's `J`/`P`/`H`
    // to discovery and its handoffs to joiners) TLS are independent
    // settings; half-configuring them is easy and otherwise silent.
    match (&tls_acceptor, &tls_connector, args.discovery.is_none()) {
        (Some(_), None, false) => eprintln_unless_stderr_is_closed!(
            "nanocached-node: WARN TLS is enabled for inbound connections only (no --tls-ca): \
             registration, heartbeats and handoffs to other nodes — and the membership token \
             they carry — go out in plaintext"
        ),
        (None, Some(_), _) => eprintln_unless_stderr_is_closed!(
            "nanocached-node: WARN TLS is enabled for outbound connections only \
             (no --tls-cert/--tls-key): client traffic and incoming M/X arrive in plaintext"
        ),
        _ => {}
    }

    let address = format!("{}:{}", args.host, args.port);
    let auth_secret = match read_auth_secret() {
        Ok(secret) => secret,
        Err(message) => {
            eprintln_unless_stderr_is_closed!("nanocached-node: {message}");
            return ExitCode::FAILURE;
        }
    };
    // An unauthenticated connection is held to a 4096-byte `A` frame (see
    // `server::UNAUTHENTICATED_MAX_REQUEST_SIZE`), so a longer secret could
    // never be presented by anyone: refuse it up front rather than start a
    // node every client is locked out of.
    if let Some(secret) = &auth_secret
        && !server::auth_frame_fits(secret.len())
    {
        eprintln_unless_stderr_is_closed!(
            "nanocached-node: {AUTH_SECRET_ENV_VAR} is {} bytes; an auth frame must fit in {} \
             bytes, so the secret can be at most ~{} bytes",
            secret.len(),
            server::UNAUTHENTICATED_MAX_REQUEST_SIZE,
            server::UNAUTHENTICATED_MAX_REQUEST_SIZE - 16
        );
        return ExitCode::FAILURE;
    }
    // Resolved before `args.discovery` is moved out below.
    let limits = connection_limits(&args);
    let heartbeat = match args.discovery {
        Some(list) => {
            let discovery_addrs: Vec<String> = list
                .split(',')
                .map(|addr| addr.trim().to_string())
                .filter(|addr| !addr.is_empty())
                .collect();

            if discovery_addrs.is_empty() {
                eprintln_unless_stderr_is_closed!(
                    "nanocached-node: --discovery requires at least one address"
                );
                return ExitCode::FAILURE;
            }

            Some(HeartbeatConfig {
                discovery_addrs,
                port: args.port,
                interval: Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS),
                auth_secret: auth_secret.clone(),
                tls_connector,
            })
        }
        None => None,
    };

    let metrics_address = args
        .metrics_port
        .map(|port| format!("{}:{port}", args.host));

    if let Err(err) = server::run(
        &address,
        heartbeat,
        auth_secret,
        tls_acceptor,
        args.max_memory,
        metrics_address,
        args.drain_timeout,
        limits,
        args.namespace_budgets,
    )
    .await
    {
        trace::finish();
        eprintln_unless_stderr_is_closed!("nanocached-node: {err}");
        return ExitCode::FAILURE;
    }

    trace::finish();
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds the argument iterator `parse_args_from` expects out of
    /// plain string literals, matching how they'd actually arrive from
    /// `std::env::args()`.
    fn args(flags: &[&str]) -> impl Iterator<Item = String> {
        flags
            .iter()
            .map(|flag| flag.to_string())
            .collect::<Vec<_>>()
            .into_iter()
    }

    #[test]
    fn heartbeat_exchange_fits_in_one_heartbeat_interval() {
        // Issue #2253: a heartbeat left unanswered is given up on at
        // `HEARTBEAT_EXCHANGE_TIMEOUT` and redialed at once, so the node's
        // next contact comes interval + exchange timeout after its last
        // answered heartbeat. That must stay within two intervals, below
        // the three-interval liveness minimum discovery enforces.
        let interval = Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS);
        assert!(server::HEARTBEAT_EXCHANGE_TIMEOUT <= interval);
        assert!(interval + server::HEARTBEAT_EXCHANGE_TIMEOUT < 3 * interval);
    }

    /// The node's heartbeat schedule, as `register_with_discovery` runs it:
    /// each heartbeat goes out one interval after the one before it was
    /// sent, at once when that time has already passed. An answered one is
    /// `Some(latency)`, the time from its send to its ack; a lost one is
    /// given up on at `HEARTBEAT_EXCHANGE_TIMEOUT` and the node redials, its
    /// next heartbeat going out `redial` after that. Returns the longest
    /// time from the send of an acknowledged heartbeat to the next ack,
    /// which is what `DISCOVERY_SILENCE_LIMIT` is measured against.
    fn longest_silence(acks: &[Option<Duration>], redial: Duration) -> Duration {
        let interval = Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS);
        let mut sent_at = Duration::ZERO;
        let mut last_acked_sent = None;
        let mut longest = Duration::ZERO;
        for ack in acks {
            match ack {
                Some(latency) => {
                    assert!(*latency < server::HEARTBEAT_EXCHANGE_TIMEOUT);
                    if let Some(last) = last_acked_sent {
                        longest = longest.max(sent_at + *latency - last);
                    }
                    last_acked_sent = Some(sent_at);
                    sent_at = (sent_at + interval).max(sent_at + *latency);
                }
                None => sent_at += server::HEARTBEAT_EXCHANGE_TIMEOUT + redial,
            }
        }
        longest
    }

    #[test]
    fn discovery_silence_limit_tolerates_ack_latency_and_one_lost_ack() {
        // Issue #2383: a re-replication pass stops once no heartbeat has
        // been acknowledged for `DISCOVERY_SILENCE_LIMIT`, which stays 3 s
        // inside the three-interval liveness minimum discovery enforces
        // (for a copy on its way when it passes).
        let interval = Duration::from_secs(DEFAULT_HEARTBEAT_INTERVAL_SECS);
        assert!(server::DISCOVERY_SILENCE_LIMIT + Duration::from_secs(3) <= 3 * interval);
        // Issue #2396: the decommission drain stops for good at the
        // three-interval minimum itself, and pauses in between.
        assert_eq!(server::DISCOVERY_MIN_LIVENESS, 3 * interval);
        assert!(server::DISCOVERY_SILENCE_LIMIT < server::DISCOVERY_MIN_LIVENESS);
        let limit = server::DISCOVERY_SILENCE_LIMIT;
        let step = Duration::from_millis(250);
        // No ack lost: any latency the exchange allows keeps the silence at
        // the interval plus that latency, under the limit.
        let mut latency = Duration::ZERO;
        while latency < server::HEARTBEAT_EXCHANGE_TIMEOUT {
            let silence = longest_silence(&[Some(latency); 6], Duration::ZERO);
            assert_eq!(silence, interval + latency);
            assert!(silence <= limit, "{latency:?} latency: {silence:?}");
            latency += step;
        }
        // One ack lost: the redial and the next ack's latency together get
        // what the limit leaves past the interval and the exchange timeout
        // (2 s); within it the pass goes on, past it it stops.
        let tolerated = limit - interval - server::HEARTBEAT_EXCHANGE_TIMEOUT;
        assert_eq!(tolerated, Duration::from_secs(2));
        let mut latency = Duration::ZERO;
        while latency <= tolerated {
            let redial = tolerated - latency;
            let silence =
                longest_silence(&[Some(latency), None, Some(latency), Some(latency)], redial);
            assert!(
                silence <= limit,
                "{latency:?} latency, {redial:?} redial: {silence:?}"
            );
            latency += step;
        }
        let silence = longest_silence(
            &[Some(Duration::ZERO), None, Some(tolerated + step)],
            Duration::ZERO,
        );
        assert!(silence > limit);
        // Two in a row: stopped whatever the latency.
        let silence = longest_silence(
            &[Some(Duration::ZERO), None, None, Some(Duration::ZERO)],
            Duration::ZERO,
        );
        assert!(silence > limit);
    }

    #[test]
    fn port_0_is_refused_with_discovery_in_either_flag_order() {
        for flags in [
            &["--port", "0", "--discovery", "127.0.0.1:8357"],
            &["--discovery", "127.0.0.1:8357", "--port", "0"],
        ] {
            let Err(ArgsError::Invalid(message)) = parse_args_from(args(flags)) else {
                panic!("{flags:?} must be rejected");
            };
            assert_eq!(
                message,
                "--port 0 cannot be used with --discovery: the node must register the port \
                 it listens on"
            );
        }
    }

    #[test]
    fn a_discovery_address_without_a_port_is_refused_at_startup() {
        let Err(ArgsError::Invalid(message)) = parse_args_from(args(&[
            "--port",
            "8356",
            "--discovery",
            "127.0.0.1:8357, 127.0.0.1",
        ])) else {
            panic!("an address without a port must be rejected");
        };
        assert_eq!(
            message,
            "invalid --discovery address \"127.0.0.1\" is not a host:port address: no port"
        );
        assert!(
            parse_args_from(args(&[
                "--port",
                "8356",
                "--discovery",
                "127.0.0.1:8357,[::1]:8357,[fe80::1%2]:8357"
            ]))
            .is_ok()
        );
    }

    #[test]
    fn port_0_is_still_accepted_standalone_and_discovery_with_a_real_port() {
        // Standalone, an ephemeral port is fine: nothing registers it.
        let parsed = parse_args_from(args(&["--port", "0"])).unwrap();
        assert_eq!(parsed.port, 0);
        assert!(parsed.discovery.is_none());

        let parsed =
            parse_args_from(args(&["--port", "8356", "--discovery", "127.0.0.1:8357"])).unwrap();
        assert_eq!(parsed.port, 8356);
        assert!(parsed.discovery.is_some());
    }

    #[test]
    fn drain_timeout_is_bounded_so_the_first_sigterm_cannot_overflow_an_instant() {
        // Regression: any `u64` was accepted, and `Instant::now() +
        // Duration::from_secs(u64::MAX)` panics when the drain starts.
        let parsed = parse_args_from(args(&["--drain-timeout", "120"])).unwrap();
        assert_eq!(parsed.drain_timeout, std::time::Duration::from_secs(120));

        let parsed = parse_args_from(args(&["--drain-timeout", "0"])).unwrap();
        assert!(parsed.drain_timeout.is_zero());

        let parsed = parse_args_from(args(&[
            "--drain-timeout",
            &MAX_DRAIN_TIMEOUT_SECS.to_string(),
        ]))
        .unwrap();
        assert_eq!(
            parsed.drain_timeout,
            std::time::Duration::from_secs(MAX_DRAIN_TIMEOUT_SECS)
        );
        // The largest accepted budget really is addable to an `Instant`.
        assert!(
            std::time::Instant::now()
                .checked_add(parsed.drain_timeout)
                .is_some()
        );

        for too_large in [
            (MAX_DRAIN_TIMEOUT_SECS + 1).to_string(),
            u64::MAX.to_string(),
        ] {
            let Err(ArgsError::Invalid(message)) =
                parse_args_from(args(&["--drain-timeout", &too_large]))
            else {
                panic!("--drain-timeout {too_large} must be rejected");
            };
            assert!(
                message.contains("--drain-timeout must be at most"),
                "{message}"
            );
        }
    }

    #[test]
    fn usage_shows_each_flags_own_default() {
        // The defaults are positional `format!` arguments: a reordered
        // argument prints one flag's value under another's name.
        let text = usage();
        let entry = |flag: &str| -> String {
            let start = text.find(&format!("\n  {flag} ")).unwrap();
            let rest = &text[start + 1..];
            let end = rest[1..].find("\n  --").map_or(rest.len(), |i| i + 1);
            rest[..end].to_string()
        };
        let expect = |flag: &str, needles: &[String]| {
            let body = entry(flag);
            for needle in needles {
                assert!(
                    body.contains(needle),
                    "{flag}: missing {needle:?} in {body}"
                );
            }
        };
        expect(
            "--max-memory",
            &[
                format!("default {} ", server::MAX_CACHE_MEMORY_BYTES),
                format!("minimum {} ", MIN_MAX_MEMORY_BYTES),
            ],
        );
        expect(
            "--max-in-flight-bytes",
            &[
                format!("default {} ", server::DEFAULT_MAX_IN_FLIGHT_BYTES),
                format!("minimum {} ", server::MIN_MAX_IN_FLIGHT_BYTES),
                "256 bytes per key".to_string(),
            ],
        );
        expect(
            "--max-connections",
            &[format!("default {})", server::DEFAULT_MAX_CONNECTIONS)],
        );
        expect(
            "--max-connections-per-ip",
            &[format!(
                "default {}, ",
                server::DEFAULT_MAX_CONNECTIONS_PER_IP
            )],
        );
        expect(
            "--namespace-budget",
            &[format!("{MIN_NAMESPACE_BUDGET_BYTES} bytes)")],
        );
    }

    #[test]
    fn connection_limit_flags_parse_and_default_correctly() {
        // Issue #126: defaults unchanged from the old compile-time
        // constants when the flags are omitted...
        let parsed = parse_args_from(args(&[])).unwrap();
        let limits = connection_limits(&parsed);
        assert_eq!(limits.max_connections, server::DEFAULT_MAX_CONNECTIONS);
        assert_eq!(
            limits.max_connections_per_ip,
            server::DEFAULT_MAX_CONNECTIONS_PER_IP
        );

        // ...and both configurable when given.
        let parsed = parse_args_from(args(&[
            "--max-connections",
            "4096",
            "--max-connections-per-ip",
            "1000",
        ]))
        .unwrap();
        let limits = connection_limits(&parsed);
        assert_eq!(limits.max_connections, 4096);
        assert_eq!(limits.max_connections_per_ip, 1000);
    }

    #[test]
    fn max_in_flight_bytes_flag_parses_defaults_and_is_floored() {
        let parsed = parse_args_from(args(&[])).unwrap();
        assert_eq!(
            connection_limits(&parsed).max_in_flight_bytes,
            server::DEFAULT_MAX_IN_FLIGHT_BYTES
        );

        let parsed = parse_args_from(args(&["--max-in-flight-bytes", "67108864"])).unwrap();
        assert_eq!(connection_limits(&parsed).max_in_flight_bytes, 67_108_864);

        for bad in [
            (server::MIN_MAX_IN_FLIGHT_BYTES - 1).to_string(),
            "0".to_string(),
            "lots".to_string(),
        ] {
            assert!(
                parse_args_from(args(&["--max-in-flight-bytes", &bad])).is_err(),
                "{bad} must be rejected"
            );
        }
    }

    #[test]
    fn an_unset_per_ip_cap_follows_a_lowered_total_down() {
        // Issue #126: --max-connections 100 alone must not keep the 256
        // per-IP default — a per-IP cap above the total could never bind.
        let parsed = parse_args_from(args(&["--max-connections", "100"])).unwrap();
        let limits = connection_limits(&parsed);
        assert_eq!(limits.max_connections, 100);
        assert_eq!(limits.max_connections_per_ip, 100);
    }

    #[test]
    fn an_explicit_per_ip_cap_above_the_total_is_rejected_in_either_flag_order() {
        for flags in [
            [
                "--max-connections",
                "100",
                "--max-connections-per-ip",
                "200",
            ],
            [
                "--max-connections-per-ip",
                "200",
                "--max-connections",
                "100",
            ],
        ] {
            let Err(ArgsError::Invalid(message)) = parse_args_from(args(&flags)) else {
                panic!("a per-IP cap above the total must be rejected");
            };
            assert!(message.contains("must not exceed"), "{message}");
        }
    }

    #[test]
    fn zero_connection_limits_are_rejected() {
        for flags in [
            ["--max-connections", "0"],
            ["--max-connections-per-ip", "0"],
        ] {
            let Err(ArgsError::Invalid(message)) = parse_args_from(args(&flags)) else {
                panic!("a zero limit must be rejected");
            };
            assert!(message.contains("at least 1"), "{message}");
        }
    }

    #[test]
    fn namespace_budget_flags_parse_and_repeat() {
        // Issue #127: repeatable, first '=' splits, empty name = the
        // default namespace.
        let parsed = parse_args_from(args(&[
            "--namespace-budget",
            "sessions=1048576",
            "--namespace-budget",
            "=4096",
        ]))
        .unwrap();
        assert_eq!(
            parsed.namespace_budgets,
            vec![
                (Bytes::from_static(b"sessions"), 1_048_576),
                (Bytes::from_static(b""), 4096),
            ]
        );
    }

    #[test]
    fn malformed_namespace_budgets_are_rejected() {
        for (flags, expect) in [
            (["--namespace-budget", "sessions"], "must look like"),
            (["--namespace-budget", "sessions=abc"], "invalid byte count"),
            (["--namespace-budget", "sessions=0"], "omit the flag"),
        ] {
            let Err(ArgsError::Invalid(message)) = parse_args_from(args(&flags)) else {
                panic!("{flags:?} must be rejected");
            };
            assert!(message.contains(expect), "{message}");
        }

        let Err(ArgsError::Invalid(message)) = parse_args_from(args(&[
            "--namespace-budget",
            "sessions=2048",
            "--namespace-budget",
            "sessions=4096",
        ])) else {
            panic!("a duplicate namespace must be rejected");
        };
        assert!(message.contains("twice"), "{message}");
    }

    #[test]
    fn namespace_budget_at_the_minimum_is_accepted() {
        // Issue #355: the floor itself is fine — only values below it can
        // never satisfy the budget (see MIN_NAMESPACE_BUDGET_BYTES).
        let parsed = parse_args_from(args(&[
            "--namespace-budget",
            &format!("sessions={MIN_NAMESPACE_BUDGET_BYTES}"),
        ]))
        .unwrap();
        assert_eq!(
            parsed.namespace_budgets,
            vec![(Bytes::from_static(b"sessions"), MIN_NAMESPACE_BUDGET_BYTES)]
        );
    }

    #[test]
    fn namespace_budget_one_byte_below_the_minimum_is_rejected() {
        // Issue #355: mirrors the --max-memory floor. A budget under
        // MIN_NAMESPACE_BUDGET_BYTES makes the namespace evict its own
        // LRU tail down to one entry on every write, forever.
        let result = parse_args_from(args(&[
            "--namespace-budget",
            &format!("sessions={}", MIN_NAMESPACE_BUDGET_BYTES - 1),
        ]));

        let Err(ArgsError::Invalid(message)) = result else {
            panic!("expected an Invalid rejection");
        };
        assert!(
            message.contains("--namespace-budget"),
            "expected the error to name the offending flag, got: {message}"
        );
    }

    #[test]
    fn max_memory_defaults_to_the_documented_256_mebibytes_when_omitted() {
        let parsed = parse_args_from(args(&[])).unwrap();
        assert_eq!(parsed.max_memory, server::MAX_CACHE_MEMORY_BYTES);
    }

    #[test]
    fn max_memory_at_the_minimum_is_accepted() {
        let parsed =
            parse_args_from(args(&["--max-memory", &MIN_MAX_MEMORY_BYTES.to_string()])).unwrap();
        assert_eq!(parsed.max_memory, MIN_MAX_MEMORY_BYTES);
    }

    #[test]
    fn max_memory_one_byte_below_the_minimum_is_rejected() {
        // Regression: `Cache::insert` (src/cache.rs) never evicts the
        // entry it just inserted, so a budget too small to hold even one
        // entry comfortably can never actually be satisfied — the cache
        // degrades into evicting everything else on every single write.
        // `--max-memory` must reject that instead of silently accepting
        // an effectively broken cache.
        let result = parse_args_from(args(&[
            "--max-memory",
            &(MIN_MAX_MEMORY_BYTES - 1).to_string(),
        ]));

        let Err(ArgsError::Invalid(message)) = result else {
            panic!("expected an Invalid rejection");
        };
        assert!(
            message.contains("--max-memory"),
            "expected the error to name the offending flag, got: {message}"
        );
    }

    #[test]
    fn max_memory_zero_is_rejected() {
        let result = parse_args_from(args(&["--max-memory", "0"]));
        assert!(matches!(result, Err(ArgsError::Invalid(_))));
    }

    #[test]
    fn max_memory_well_above_the_minimum_is_accepted() {
        let parsed = parse_args_from(args(&["--max-memory", "268435456"])).unwrap();
        assert_eq!(parsed.max_memory, 268_435_456);
    }

    #[test]
    fn an_invalid_max_memory_value_is_still_reported_as_a_parse_error_not_a_range_error() {
        let result = parse_args_from(args(&["--max-memory", "not-a-number"]));
        let Err(ArgsError::Invalid(message)) = result else {
            panic!("expected an Invalid rejection");
        };
        assert!(message.contains("invalid value for --max-memory"));
    }
}
