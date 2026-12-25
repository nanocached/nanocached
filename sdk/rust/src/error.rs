use std::collections::HashMap;
use std::fmt;

/// Every error this SDK returns on its own behalf.
///
/// `Clone` so a failed reconnect dial's error can be cached (per-address
/// reconnect cooldown, `Options::reconnect_cooldown`) and handed back
/// verbatim to every caller that hits the cooldown window, instead of
/// only the dial's own original caller ever seeing it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error {
    /// get/set/delete after `close()`; `close()` itself is idempotent.
    AlreadyClosed,
    /// A node answered `W` (staged node join): per its own view of cluster
    /// membership it doesn't hold this key — the caller's routing table
    /// is stale. The client catches this internally to refresh the node
    /// list and retry once; it only escapes when that retry also fails,
    /// or in single-node mode where there is no discovery to refresh
    /// from.
    WrongNode,
    /// A discovery server answered `L` with `B` — it is inside its
    /// startup grace (discovery HA), re-learning membership after a restart.
    /// Try another address, or retry shortly.
    DiscoveryBusy,
    /// `incr`/`decr` (issue #129) answered `T`: the key exists but its
    /// stored value isn't INCR's counter grammar (a plain signed decimal
    /// integer), or applying the delta would overflow `i64`. Never
    /// transient — retrying the same delta against the same stored value
    /// cannot succeed — unlike `ConnectionLost`, which a redial may
    /// recover from.
    NotNumeric,
    /// Retryable-error status `R` (issue #125): this one request failed
    /// transiently three times in a row (e.g. `nanocached-proxy`'s
    /// upstream node was briefly unreachable and survived its own
    /// refresh-and-retry, more than once) even after this SDK's own
    /// bounded, same-connection retry (up to 2 retries, 50ms then 100ms
    /// apart). The connection itself is fine — it was never closed or
    /// redialed to produce this error, and stays usable for whatever the
    /// caller does next. Retrying the operation again, later, is
    /// reasonable; unlike [`Self::ConnectionLost`], this SDK does not
    /// retry it a second time on its own past the bounded retry already
    /// spent producing this error.
    Retryable(String),
    /// A connection-level failure; the client redials lazily on the next
    /// use, and in cluster mode retries once through a node-list refresh.
    ConnectionLost(String),
    /// Internal-only sibling of [`Self::ConnectionLost`] (issue #225):
    /// produced solely by `Connection::single_attempt`'s post-write path,
    /// when the request's frame had already been fully written to the
    /// socket before the reply was lost — the server may or may not have
    /// already received and applied it. `get`/`set`/`delete`/`clear`
    /// (idempotent) fold this back into a plain `ConnectionLost` and keep
    /// retrying via redial exactly as before; `incr`/`decr`, the CAS
    /// methods, and `delete_if_matches` (none of which are idempotent)
    /// use it to skip that retry — replaying them could double-apply an
    /// effect the server already committed — and surface it to their own
    /// caller as a plain `ConnectionLost` instead. No public method ever
    /// returns this variant; if one does, that's a bug.
    ///
    /// Hidden from the documentation and **not part of the API**: do not
    /// match on it. It is how the client passes this fact between its own
    /// layers, and may be removed or renamed in any release.
    #[doc(hidden)]
    ConnectionLostAfterSend(String),
    /// Internal-only sibling of [`Self::ConnectionLost`]: the request
    /// deadline expired with this request still unanswered. The peer was
    /// reachable and simply did not answer in time, so the client's
    /// redial-and-retry for idempotent requests does not apply — a second
    /// attempt would most likely wait out another whole deadline (a
    /// replica that stopped reading made a cluster `set` take twice the
    /// request timeout) and would re-send a write the peer may still
    /// apply. Folded back into a plain `ConnectionLost` before any public
    /// method returns it, exactly like [`Self::ConnectionLostAfterSend`].
    ///
    /// Hidden from the documentation and **not part of the API**, for the
    /// same reason.
    #[doc(hidden)]
    ConnectionLostTimedOut(String),
    /// Internal-only: a replica follow-up was not sent, because a later
    /// call has written, or may be writing, one of its keys. The connection
    /// is untouched and stays usable. Never returned by a public method.
    ///
    /// Hidden from the documentation and **not part of the API**, like
    /// [`Self::ConnectionLostAfterSend`].
    #[doc(hidden)]
    NotAdmitted,
    /// `touch`/`get_and_touch` (issue #825) against a node that predates
    /// the `t` command, and (issue #871) `touch_many`/`get_many_and_touch`
    /// against one that predates `y`: such a node answers `En` and closes
    /// the connection. The SDK only sends frames it has validated, so a
    /// node's `En` to a touch means it does not know the command —
    /// upgrade every node to a release that includes it. `command` is the
    /// wire command the node did not know: `"t"` or `"y"`. Only an `En`
    /// is this: a bare disconnect, or an `E` that is not an `En` (the
    /// proxy answers a bare `E` when a touch's outcome is unknown), cannot
    /// be told apart from any other lost connection and stays
    /// [`Self::ConnectionLost`].
    ServerTooOld { command: &'static str },
    /// The server rejected the `A` handshake's secret — either the server
    /// requires one and none was configured, or the configured one is
    /// wrong. Never transient: retrying with the same configuration
    /// cannot succeed (issue #47), unlike `ConnectionLost`, which a redial
    /// may recover from. Distinct from `Protocol`, which is reserved for
    /// the server sending something the wire protocol doesn't allow at
    /// all, not a well-formed rejection of credentials.
    Authentication(String),
    /// The server said something the protocol doesn't allow, outside a
    /// reply to a request: the handshake, discovery's node list, or a
    /// node's `En` to a command other than touch. A reply to a request
    /// that cannot be parsed poisons the connection and is a
    /// [`Self::ConnectionLost`] instead, retried like one.
    Protocol(String),
    /// The caller passed something that could never be meant.
    InvalidArgument(String),
    /// `get` decodes the value as UTF-8 with a strict decoder; a value
    /// that isn't valid UTF-8 raises this instead of lossily replacing
    /// the invalid bytes. Use `get_bytes` for the raw value.
    InvalidUtf8(std::string::FromUtf8Error),
    /// `get`/`get_bytes` when a value with `compress` enabled can't be
    /// interpreted — almost always a `compress` mismatch between clients
    /// sharing this key (value compression's compatibility caveat: every
    /// client touching a given keyspace must agree on `compress`), not a
    /// transient failure.
    ///
    /// Present whether or not the `compression` feature is on, so the set of
    /// variants does not depend on which features other crates in the build
    /// enable.
    Decompression(String),
    /// `incr`/`decr` (issue #321) on a client constructed with `compress`
    /// enabled: the protocol has no marker byte on an INCR result, so a
    /// compressed replica write or a `get` of an incremented key can never
    /// round-trip safely. Raised before any I/O — disable `compress` or
    /// use a separate client for counters.
    CompressionIncompatible,
    /// issue #151 — `get_many`/`get_many_bytes` when some keys are still
    /// wrong-node after the one bounded refresh-and-retry every batch
    /// gets (the per-key analogue of `get`/`get_bytes`' own `W`
    /// refresh-and-retry). Carries every key that DID resolve — a batch
    /// never fails as a whole (docs/protocol.html#multi), so a handful
    /// of stale placements shouldn't force discarding an otherwise
    /// successful batch. `set_many`/`set_many_bytes` have nothing to
    /// attach, so they return a plain [`Self::WrongNode`] on the same
    /// condition. In single-node/proxy mode a `W` propagates
    /// immediately, exactly as `get`/`get_bytes`' own single-mode
    /// behavior does — there is no ring to refresh against.
    PartialWrongNode(HashMap<String, Vec<u8>>),
    /// As [`Self::PartialWrongNode`], but returned by `get_many` — the
    /// UTF-8-decoded counterpart, produced once
    /// [`Self::PartialWrongNode`]'s own map has been decoded the same
    /// way a successful `get_many` decodes `get_many_bytes`' own result,
    /// except that a value that is not valid UTF-8 is left out of the map
    /// instead of replacing this error with [`Self::InvalidUtf8`]
    /// (`get_many_bytes` still returns its bytes).
    PartialWrongNodeText(HashMap<String, String>),
    /// `get_many_and_touch_bytes` (issue #924) in a cluster when one
    /// primary answered `En` to `y` while other primaries had already
    /// resolved their keys: [`Self::ServerTooOld`] with the hits that DID
    /// resolve attached. With `Some(0)` those values were consumed on the
    /// nodes that returned them and cannot be read again, so they are not
    /// dropped. Code that matches [`Self::ServerTooOld`] to detect a node
    /// that predates `y` must match this and
    /// [`Self::PartialServerTooOldText`] too. `touch_many` has nothing
    /// partial worth attaching and returns the plain
    /// [`Self::ServerTooOld`], as does a call where nothing resolved
    /// elsewhere.
    PartialServerTooOld(HashMap<String, Vec<u8>>),
    /// As [`Self::PartialServerTooOld`], but returned by
    /// `get_many_and_touch` — the UTF-8-decoded counterpart (see
    /// [`Self::PartialWrongNodeText`]).
    PartialServerTooOldText(HashMap<String, String>),
    /// `get_many`/`get_many_bytes` when a connection loss left part of
    /// the batch unresolved while another part did resolve. In
    /// single-node/proxy mode (issue #411): a chunked batch (issue #222)
    /// split into more than one `m` sub-frame, and a connection failure
    /// on chunk N>1 — after the SDK's own transparent reconnect-and-retry
    /// for that chunk (`apply_reconnecting`) also failed — aborted the
    /// batch; carries every key that DID resolve from the chunk(s) that
    /// landed before the failure. In cluster mode: some keys' every owner
    /// was unreachable at the connection level (the batch reads a key
    /// from its next owner when one cannot be reached, the way a single
    /// `get` does) while other keys resolved; carries those. Either way
    /// the boxed error is the underlying connection error, so a bare
    /// connection error never wrongly implies nothing was read at all.
    /// Mirrors [`Self::PartialWrongNode`]'s shape. Never raised when
    /// nothing resolved — there is no partial data then, so the plain
    /// underlying error propagates instead.
    PartialConnectionLost(HashMap<String, Vec<u8>>, Box<Error>),
    /// As [`Self::PartialConnectionLost`], but returned by `get_many` —
    /// the UTF-8-decoded counterpart (see [`Self::PartialWrongNodeText`]).
    PartialConnectionLostText(HashMap<String, String>, Box<Error>),
    /// issue #411 — `set_many`/`set_many_bytes`' write-side analogue of
    /// [`Self::PartialConnectionLost`]. In single-node/proxy mode: a
    /// chunked batch's connection was lost on chunk N>1 after the SDK's
    /// own reconnect-and-retry for that chunk also failed. In cluster
    /// mode: some keys' primary could not be reached at the connection
    /// level on both passes (no `W` was ever received — a dead node is
    /// never reported as a wrong-node answer); carries the keys whose
    /// primary did acknowledge. Unlike
    /// [`Self::WrongNode`] (which `set_many`/`set_many_bytes` return
    /// plain, with nothing to attach, since a successful set has no
    /// value to return), this condition DOES have something meaningful
    /// to report: carries every key confirmed stored by the chunk(s)
    /// that landed before the failure, plus the underlying connection
    /// error.
    PartialConnectionLostKeys(std::collections::HashSet<String>, Box<Error>),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::AlreadyClosed => write!(f, "nanocached: this client is closed"),
            Error::WrongNode => {
                write!(f, "nanocached: this node does not hold the requested key")
            }
            Error::NotAdmitted => write!(f, "nanocached: a later write to the key came first"),
            Error::DiscoveryBusy => write!(
                f,
                "nanocached: the discovery server is busy: warming up after a restart, or its replication factor disagrees with the cluster's"
            ),
            Error::NotNumeric => write!(
                f,
                "nanocached: the stored value is not an integer INCR can operate on"
            ),
            Error::CompressionIncompatible => write!(
                f,
                "nanocached: incr/decr is incompatible with value compression (disable compress or use a separate client)"
            ),
            Error::ServerTooOld { command } => write!(
                f,
                "nanocached: the server does not know the {} command ({command}) — upgrade every node to a release that includes it",
                if *command == "t" { "touch" } else { "batched touch" }
            ),
            Error::ConnectionLost(message)
            | Error::ConnectionLostAfterSend(message)
            | Error::ConnectionLostTimedOut(message)
            | Error::Protocol(message)
            | Error::Authentication(message)
            | Error::Retryable(message) => write!(f, "{message}"),
            Error::InvalidArgument(message) => write!(f, "{message}"),
            Error::InvalidUtf8(error) => {
                write!(f, "nanocached: value is not valid UTF-8: {error}")
            }
            Error::Decompression(message) => write!(f, "{message}"),
            Error::PartialServerTooOld(_) | Error::PartialServerTooOldText(_) => write!(
                f,
                "nanocached: the server does not know the batched touch command (y) — \
                 upgrade every node to a release that includes it (the keys that did resolve are attached)"
            ),
            Error::PartialWrongNode(_) | Error::PartialWrongNodeText(_) => write!(
                f,
                "nanocached: some keys in this batch are still wrong-node after a refresh-and-retry"
            ),
            Error::PartialConnectionLost(_, cause)
            | Error::PartialConnectionLostText(_, cause) => write!(
                f,
                "nanocached: some keys in this batch could not be read because their \
                 connection was lost (the keys that did resolve are attached): {cause}"
            ),
            Error::PartialConnectionLostKeys(_, cause) => write!(
                f,
                "nanocached: some keys in this batch could not be stored because their \
                 primary's connection was lost (the keys that were stored are attached): {cause}"
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::InvalidUtf8(error) => Some(error),
            Error::PartialConnectionLost(_, cause)
            | Error::PartialConnectionLostText(_, cause)
            | Error::PartialConnectionLostKeys(_, cause) => Some(cause.as_ref()),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Error::ConnectionLost(format!("nanocached: connection failed: {error}"))
    }
}

pub type Result<T> = std::result::Result<T, Error>;
