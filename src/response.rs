use crate::cache::CacheStats;
use crate::key::Key;
use bytes::Bytes;
use std::fmt::Write as _;
use std::time::Duration;

/// Issue #129: `Response::Incremented`'s optional `<ttl-seconds>` header
/// field — a leading space plus the whole-seconds count when `ttl` is
/// `Some`, or nothing at all when it's `None` (same "present field or no
/// field" shape `S`'s own optional TTL field uses on the request side).
/// Whole seconds, rounded up — see `ttl_wire_seconds`.
fn ttl_field(ttl: Option<Duration>) -> String {
    ttl.map(|ttl| format!(" {}", ttl_wire_seconds(ttl)))
        .unwrap_or_default()
}

/// A TTL as the whole seconds put on the wire, rounded up. The protocol has
/// no sub-second TTL, and `0` is a value of its own: a copy forwarded with
/// `0` is stored already expired (`S`) or becomes a delete (`U`), and an SDK
/// replicating a reply's TTL reads `0` as "no expiry" or as "expire now",
/// depending on the SDK. A remaining TTL of 0.9 s rounded down to `0` made
/// the copy immortal or dead at once; rounded up it is 1 s, so a replica
/// outlives its primary by less than a second at most. A zero `Duration`
/// stays `0`: that is the expiring touch, forwarded as such.
pub(crate) fn ttl_wire_seconds(ttl: Duration) -> u64 {
    ttl.as_secs() + u64::from(ttl.subsec_nanos() > 0)
}

/// One key's outcome inside a `Response::Multi` (issues #128/#150) — the
/// per-key partial-result states a batched `m` request can answer with.
/// `WrongNode` is never produced by `Command::MultiGet`'s own `execute`
/// (which only ever sees keys the connection handler has already
/// confirmed this node owns); the handler splices it in per-key for the
/// ones it doesn't, mirroring the single-key `G`/`Response::WrongNode`
/// path instead of failing the whole frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultiEntry {
    Value(Bytes),
    Miss,
    WrongNode,
}

/// One key's outcome inside a `Response::MultiAck` (issue #150) — `o`'s
/// per-key roster. No `Miss` counterpart: a set can't miss. `WrongNode`
/// is spliced in by the connection handler exactly like `MultiEntry`'s —
/// `Command::MultiSet::execute` only ever produces `Stored`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultiAckEntry {
    Stored,
    WrongNode,
}

/// One key's outcome inside a `Response::MultiTouch` — a plain `y`'s
/// per-key roster. `Miss` is a key with no live entry; `WrongNode` is
/// spliced in by the connection handler like `MultiEntry`'s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultiTouchEntry {
    Touched,
    Miss,
    WrongNode,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Response {
    Value(Bytes),
    /// Issues #128/#150: reply to `m` (`Command::MultiGet`) — one
    /// `MultiEntry` per requested key, in request order. Wire form:
    /// `M <n> <r-1>...<r-n> [tag]\n<values of the hits, concatenated in
    /// order>`, where each `<r-i>` is a decimal byte length (hit), `-`
    /// (miss), or `W` (wrong node) — see `encode`.
    Multi(Vec<MultiEntry>),
    /// Issue #150: reply to `o` (`Command::MultiSet`) — one
    /// `MultiAckEntry` per requested key, in request order. Wire form:
    /// `O <n> <r-1>...<r-n> [tag]\n` (no body — nothing to echo back for
    /// a write, unlike `M`'s hit values), where each `<r-i>` is `S`
    /// (stored) or `W` (wrong node). Never confused with the `On`/`OnT`
    /// AuthOk identity reply: that only ever appears as the very first
    /// reply on a connection, right after its `A` frame — no other
    /// request produces an `O`-leading reply.
    MultiAck(Vec<MultiAckEntry>),
    /// Reply to a `y` without `G` (`Command::MultiTouch`) — one
    /// `MultiTouchEntry` per requested key, in request order. Wire form:
    /// `Y <n> <r-1>...<r-n> [tag]\n` (no body), where each `<r-i>` is `S`
    /// (touched), `N` (no live entry) or `W` (wrong node). A `y` with `G`
    /// answers with `Multi`, like `m`.
    MultiTouch(Vec<MultiTouchEntry>),
    Stored,
    /// `Stored`, for a `U` (handoff) that found the key already holding
    /// exactly that value: the same `S\n` on the wire, told apart only
    /// so a leaving node does not relay to its entrant what changed
    /// nothing here — see `Cache::handoff_set`.
    StoredUnchanged,
    Deleted,
    NotFound,
    /// `NotFound`, for a `u` (relayed delete) that found the key gone and
    /// already tombstoned: the same `N\n` on the wire, told apart only
    /// so a leaving node does not relay to its entrant the echo of a
    /// delete it has relayed — see `Cache::handoff_delete`.
    NotFoundRepeated,
    Busy,
    AuthOk,
    Unauthorized,
    /// A request this node will not run: one `parse` rejected (an
    /// unknown command, a malformed length or TTL, an empty key) or one
    /// over the request-size limit. The same `En\n` bytes as
    /// `Unauthorized` — `docs/protocol.html` lists one `E` status for
    /// all of them — and always followed by the server closing the
    /// connection; a separate variant only so the two reasons read
    /// apart at the call sites.
    Malformed,
    /// Staged node join: acknowledges an `M` (migrate) request was received and
    /// parsed — not that the handoff it kicks off has finished. That
    /// completion is reported separately, node-to-discovery, via `C`.
    /// Carries how many of this node's entries it's the designated
    /// sender for (size-derived migration timeout) — a one-off count taken before any
    /// transfer starts, purely so discovery can size its migration
    /// timeout, not a transfer plan.
    MigrationAccepted(usize),
    /// An `M` arrived while this node's single migration slot was already
    /// occupied by another active (not merely stale-and-unswept) handoff
    /// for a *different* `joining_name` — see `MigrationGuard::new`. A
    /// retry of `M` for the SAME `joining_name` (the expected way to hit
    /// an occupied slot — a discovery retry after a lost ack, see
    /// `send_migrate_with_retry`) is instead answered idempotently with a
    /// repeated `MigrationAccepted` carrying the same entry count, once
    /// the original `M` has computed it; only the brief window before
    /// that count is available still answers a same-name retry with this
    /// rejection. Deliberately doesn't parse as `MigrationAccepted`'s `A
    /// <entries>\n` ack, so `send_migrate`
    /// (`src/bin/nanocached-discovery.rs`) treats it as a failed send and
    /// retries via the existing `send_migrate_with_retry` path instead of
    /// being told the handoff started when it never did.
    MigrationRejected,
    /// Staged node join: acknowledges an `X` (cancel migration) request was
    /// received and parsed — not that any in-progress handoff it names
    /// was actually found and aborted (a cancel for an already-finished
    /// or never-started handoff is a safe no-op on the node's side).
    MigrationCancelled,
    /// Staged node join: this node no longer (or not yet) owns the key a `G`/`S`/
    /// `D` named, per this node's own current view of cluster membership
    /// (see `NodeContext::known_ring`) — the client's view of `L` is
    /// stale. Carries no forwarding address; the client is expected to
    /// re-fetch `L` from discovery and recompute where the key belongs,
    /// not trust this node to know or proxy the request.
    WrongNode,
    /// In answer to `c`/`F` (issue #106): how many entries were dropped
    /// — informational, the wire form is a bare `C`.
    Cleared(usize),
    /// In answer to `Incr` (issue #129): the counter's new value plus its
    /// entry's remaining TTL, if it has one. Wire form:
    /// `I <value-length> [ttl-seconds] [tag]\n<value>` — a dedicated
    /// marker (not `V`) because, unlike `Value`, the TTL genuinely has to
    /// be on the wire: an SDK or the proxy fanning the *result* of a
    /// successful INCR out to replicas (client-side replication — see
    /// `src/server.rs`'s `Incr` connection handler for the node-local
    /// mirror of the same "forward the result, never the op itself"
    /// rule) only ever sees wire bytes, and would otherwise silently
    /// strip the counter's TTL on every replica. The optional TTL field
    /// follows `S`'s own `[ttl] [tag]` idiom: a present-but-unlabeled
    /// trailing field, disambiguated only by the connection's
    /// already-known tagged-or-not mode, never guessed frame by frame.
    /// TTL rounds up to whole seconds (`ttl_wire_seconds`), as every other
    /// TTL this protocol forwards does.
    Incremented(Bytes, Option<Duration>),
    /// In answer to `Touch` (issue #823): the value of the entry whose
    /// expiry was just replaced, plus the TTL now in effect (`None`: it
    /// never expires). Wire form, for the `G` (get-and-touch) request:
    /// `V <value-length> [ttl-seconds] [tag]\n<value>` — a `V` like a
    /// read's, with `Incremented`'s optional TTL field in the same
    /// position and disambiguated the same way, by the connection's
    /// already-known tagged-or-not mode. A touch without `G` answers a
    /// bare `S`: the connection handler maps this to `Stored` for it, and
    /// uses the value only to forward the touch's result to a joiner or an
    /// entrant (see `ForwardedResult`).
    Touched(Bytes, Option<Duration>),
    /// In answer to `Incr` (issue #129) when the key exists but its
    /// stored value isn't INCR's decimal-ASCII `i64` grammar, or applying
    /// `delta` would overflow `i64`. Deliberately distinct from
    /// `NotFound`, so a caller (e.g. the Django adapter's `incr`/`decr`)
    /// can tell "no such key" from "wrong type" apart.
    NotNumeric,
    /// Internal-only (staged node join), in answer to `Command::PeekEntry` — zero
    /// or one entry, each with its remaining TTL. Never encoded for a wire
    /// client, see `encode`.
    Entries(Vec<(Key, Bytes, Option<Duration>)>),
    /// Internal-only (staged node join), in answer to `Command::ListEntries` — a
    /// keys-only snapshot (see `Cache::keys`'s doc comment for why this
    /// carries no values or TTLs). Never encoded for a wire client, see
    /// `encode`.
    Keys(Vec<Key>),
    /// Internal-only (staged node join), in answer to `Command::MarkMigrated`.
    Marked,
    /// Internal-only (staged node join), in answer to `Command::UnmarkMigratedMany`.
    Unmarked,
    /// Internal-only (staged node join), in answer to `Command::Sweep` — how many
    /// entries the sweep actually removed, and whether its queue still holds
    /// candidates (`Cache::has_sweep_backlog`, issue #1939): what `run_sweep`
    /// loops on, since `removed` can fall short of a full budget with a
    /// backlog left.
    Swept {
        removed: usize,
        backlog: bool,
    },
    /// Internal-only (issue #582), in answer to `Command::ReclaimUnowned`:
    /// how many entries the pass removed, or `paused` when the cache saw a
    /// handoff write too recently for any reclaim to be safe (see
    /// `Cache::reclaim_unowned`). `handoff_writes` (issue #594) is how
    /// many handoff writes the cache has ever taken, as of the start of
    /// the call — what `run_reclaim` compares between passes to know
    /// whether a snapshot is worth taking.
    Reclaimed {
        removed: usize,
        paused: bool,
        handoff_writes: u64,
    },
    /// Internal-only (issue #124), in answer to `Command::Stats` — the
    /// metrics endpoint's snapshot. Boxed: the snapshot is by far the
    /// largest variant and would otherwise inflate every `Response`.
    Stats(Box<CacheStats>),
}

/// `Response::Multi`'s shared wire encoding for both `encode` and
/// `encode_with_tag` — see `Response::Multi`'s doc comment for the frame
/// grammar.
fn encode_multi(entries: &[MultiEntry], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("M {}", entries.len());
    let mut values_len = 0;

    for entry in entries {
        match entry {
            MultiEntry::Value(value) => {
                let _ = write!(header, " {}", value.len());
                values_len += value.len();
            }
            MultiEntry::Miss => header.push_str(" -"),
            MultiEntry::WrongNode => header.push_str(" W"),
        }
    }

    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');

    let mut encoded = Vec::with_capacity(header.len() + values_len);
    encoded.extend_from_slice(header.as_bytes());

    for entry in entries {
        if let MultiEntry::Value(value) = entry {
            encoded.extend_from_slice(value);
        }
    }

    encoded
}

/// `Response::MultiAck`'s shared wire encoding for both `encode` and
/// `encode_with_tag` — see `Response::MultiAck`'s doc comment for the
/// frame grammar. No body: unlike `encode_multi`, a set has no value to
/// echo back.
fn encode_multi_ack(entries: &[MultiAckEntry], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("O {}", entries.len());

    for entry in entries {
        match entry {
            MultiAckEntry::Stored => header.push_str(" S"),
            MultiAckEntry::WrongNode => header.push_str(" W"),
        }
    }

    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');

    header.into_bytes()
}

/// `Response::MultiTouch`'s shared wire encoding for both `encode` and
/// `encode_with_tag` — see its doc comment for the frame grammar.
fn encode_multi_touch(entries: &[MultiTouchEntry], tag: Option<u32>) -> Vec<u8> {
    let mut header = format!("Y {}", entries.len());

    for entry in entries {
        match entry {
            MultiTouchEntry::Touched => header.push_str(" S"),
            MultiTouchEntry::Miss => header.push_str(" N"),
            MultiTouchEntry::WrongNode => header.push_str(" W"),
        }
    }

    if let Some(tag) = tag {
        let _ = write!(header, " {tag}");
    }
    header.push('\n');

    header.into_bytes()
}

impl Response {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Stored | Self::StoredUnchanged => b"S\n".to_vec(),
            Self::Deleted => b"D\n".to_vec(),
            Self::NotFound | Self::NotFoundRepeated => b"N\n".to_vec(),
            Self::Busy => b"B\n".to_vec(),
            Self::AuthOk => b"On\n".to_vec(),
            Self::Unauthorized => b"En\n".to_vec(),
            Self::Malformed => b"En\n".to_vec(),
            Self::MigrationAccepted(entries) => format!("A {entries}\n").into_bytes(),
            Self::MigrationRejected => b"R\n".to_vec(),
            Self::MigrationCancelled => b"A\n".to_vec(),
            Self::WrongNode => b"W\n".to_vec(),
            Self::Cleared(_) => b"C\n".to_vec(),
            Self::NotNumeric => b"T\n".to_vec(),

            Self::Value(value) => {
                let length = value.len().to_string();

                let mut encoded = Vec::with_capacity(2 + length.len() + 1 + value.len());

                encoded.extend_from_slice(b"V ");
                encoded.extend_from_slice(length.as_bytes());
                encoded.push(b'\n');
                encoded.extend_from_slice(value);

                encoded
            }

            Self::Incremented(value, ttl) => {
                let header = format!("I {}{}\n", value.len(), ttl_field(*ttl));

                let mut encoded = Vec::with_capacity(header.len() + value.len());
                encoded.extend_from_slice(header.as_bytes());
                encoded.extend_from_slice(value);

                encoded
            }

            Self::Touched(value, ttl) => {
                let header = format!("V {}{}\n", value.len(), ttl_field(*ttl));

                let mut encoded = Vec::with_capacity(header.len() + value.len());
                encoded.extend_from_slice(header.as_bytes());
                encoded.extend_from_slice(value);

                encoded
            }

            Self::Multi(entries) => encode_multi(entries, None),
            Self::MultiAck(entries) => encode_multi_ack(entries, None),
            Self::MultiTouch(entries) => encode_multi_touch(entries, None),

            Self::Entries(_)
            | Self::Keys(_)
            | Self::Marked
            | Self::Unmarked
            | Self::Swept { .. }
            | Self::Reclaimed { .. }
            | Self::Stats(_) => {
                unreachable!(
                    "internal-only response (staged node join): never sent to a wire client, only \
                     matched directly in Rust by the migration task"
                )
            }
        }
    }

    /// Echoed response tags: tagged-mode encoding — echoes the request's tag as the
    /// response's last header field, so the client's read loop can verify
    /// request/response alignment before dispatching to a caller. Only
    /// responses to `G`/`S`/`D` (the pipelined commands) have a tagged
    /// form; everything else stays on `encode`.
    pub fn encode_with_tag(&self, tag: u32) -> Vec<u8> {
        match self {
            Self::Stored | Self::StoredUnchanged => format!("S {tag}\n").into_bytes(),
            Self::Deleted => format!("D {tag}\n").into_bytes(),
            Self::NotFound | Self::NotFoundRepeated => format!("N {tag}\n").into_bytes(),
            Self::WrongNode => format!("W {tag}\n").into_bytes(),
            Self::Cleared(_) => format!("C {tag}\n").into_bytes(),
            Self::NotNumeric => format!("T {tag}\n").into_bytes(),

            Self::Value(value) => {
                let header = format!("V {} {tag}\n", value.len());

                let mut encoded = Vec::with_capacity(header.len() + value.len());
                encoded.extend_from_slice(header.as_bytes());
                encoded.extend_from_slice(value);

                encoded
            }

            Self::Incremented(value, ttl) => {
                let header = format!("I {}{} {tag}\n", value.len(), ttl_field(*ttl));

                let mut encoded = Vec::with_capacity(header.len() + value.len());
                encoded.extend_from_slice(header.as_bytes());
                encoded.extend_from_slice(value);

                encoded
            }

            Self::Touched(value, ttl) => {
                let header = format!("V {}{} {tag}\n", value.len(), ttl_field(*ttl));

                let mut encoded = Vec::with_capacity(header.len() + value.len());
                encoded.extend_from_slice(header.as_bytes());
                encoded.extend_from_slice(value);

                encoded
            }

            Self::Multi(entries) => encode_multi(entries, Some(tag)),
            Self::MultiAck(entries) => encode_multi_ack(entries, Some(tag)),
            Self::MultiTouch(entries) => encode_multi_touch(entries, Some(tag)),

            // A `U`/`u` with the wrong membership token (see the
            // connection handler) on a tagged connection: answered with the
            // protocol's tagged `R` form, like any other request that
            // failed and may be retried, rather than panicking the
            // connection task. Never sent to a legitimate peer — handoff
            // senders connect untagged and get the bare `R\n`.
            Self::MigrationRejected => format!("R {tag}\n").into_bytes(),

            _ => unreachable!(
                "only G/S/D/i/t/m/o/c/F/k/x responses and a rejected U/u have a tagged form \
                 (echoed response tags)"
            ),
        }
    }

    /// Echoed response tags: identity reply to an extended `A <len> T` — echoes the
    /// tag capability as a `T` between the server-type byte and the LF
    /// (`OnT\n`/`EnT\n`), sent only to clients that asked, so a plain `A`
    /// keeps the exact three-byte reply older SDKs hard-read.
    pub fn encode_identity_tagged(&self) -> Vec<u8> {
        match self {
            Self::AuthOk => b"OnT\n".to_vec(),
            Self::Unauthorized => b"EnT\n".to_vec(),
            _ => unreachable!(
                "only identity replies have a tag-capability form (echoed response tags)"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rejected_migration_has_a_tagged_form_so_a_tagged_u_cannot_panic_the_encoder() {
        assert_eq!(Response::MigrationRejected.encode(), b"R\n".to_vec());
        assert_eq!(
            Response::MigrationRejected.encode_with_tag(42),
            b"R 42\n".to_vec()
        );
    }

    #[test]
    fn cleared_encodes_as_a_bare_c_with_an_optional_tag() {
        assert_eq!(Response::Cleared(3).encode(), b"C\n".to_vec());
        assert_eq!(Response::Cleared(0).encode_with_tag(9), b"C 9\n".to_vec());
    }

    #[test]
    fn encodes_stored_response() {
        assert_eq!(Response::Stored.encode(), b"S\n");
    }

    #[test]
    fn encodes_deleted_response() {
        assert_eq!(Response::Deleted.encode(), b"D\n");
    }

    #[test]
    fn encodes_not_found_response() {
        assert_eq!(Response::NotFound.encode(), b"N\n");
    }

    #[test]
    fn encodes_busy_response() {
        assert_eq!(Response::Busy.encode(), b"B\n");
    }

    #[test]
    fn encodes_auth_ok_response() {
        assert_eq!(Response::AuthOk.encode(), b"On\n");
    }

    #[test]
    fn encodes_unauthorized_response() {
        assert_eq!(Response::Unauthorized.encode(), b"En\n");
        assert_eq!(Response::Malformed.encode(), b"En\n");
    }

    #[test]
    fn encodes_migration_accepted_response_with_its_entry_count() {
        assert_eq!(Response::MigrationAccepted(0).encode(), b"A 0\n");
        assert_eq!(Response::MigrationAccepted(42).encode(), b"A 42\n");
    }

    #[test]
    fn encodes_migration_rejected_response() {
        assert_eq!(Response::MigrationRejected.encode(), b"R\n");
    }

    #[test]
    fn encodes_wrong_node_response() {
        assert_eq!(Response::WrongNode.encode(), b"W\n");
    }

    #[test]
    fn encodes_value_response() {
        let response = Response::Value(Bytes::from_static(b"Alice"));

        assert_eq!(response.encode(), b"V 5\nAlice");
    }

    #[test]
    fn encodes_binary_value_response() {
        let response = Response::Value(Bytes::from(vec![0xff, 0x00, b'\r', b'\n']));

        assert_eq!(response.encode(), b"V 4\n\xff\x00\r\n",);
    }

    #[test]
    fn encodes_incremented_response_without_a_ttl() {
        let response = Response::Incremented(Bytes::from_static(b"11"), None);

        assert_eq!(response.encode(), b"I 2\n11");
        assert_eq!(response.encode_with_tag(4), b"I 2 4\n11");
    }

    #[test]
    fn encodes_incremented_response_with_a_ttl() {
        let response =
            Response::Incremented(Bytes::from_static(b"11"), Some(Duration::from_secs(60)));

        assert_eq!(response.encode(), b"I 2 60\n11");
        assert_eq!(response.encode_with_tag(4), b"I 2 60 4\n11");
    }

    #[test]
    fn encodes_incremented_response_rounds_a_sub_second_ttl_up() {
        let response =
            Response::Incremented(Bytes::from_static(b"11"), Some(Duration::from_millis(1500)));

        assert_eq!(response.encode(), b"I 2 2\n11");

        // Under a second left is 1, not 0: a 0 is read as "no expiry" or as
        // "expire now" by whoever replicates the reply.
        let nearly_gone =
            Response::Incremented(Bytes::from_static(b"11"), Some(Duration::from_millis(900)));
        assert_eq!(nearly_gone.encode(), b"I 2 1\n11");
        assert_eq!(nearly_gone.encode_with_tag(4), b"I 2 1 4\n11");
    }

    #[test]
    fn a_zero_ttl_stays_zero_on_the_wire() {
        assert_eq!(ttl_wire_seconds(Duration::ZERO), 0);
        assert_eq!(ttl_wire_seconds(Duration::from_nanos(1)), 1);
        assert_eq!(ttl_wire_seconds(Duration::from_secs(60)), 60);
    }

    #[test]
    fn encodes_touched_response_as_a_value_with_an_optional_ttl() {
        let without = Response::Touched(Bytes::from_static(b"Alice"), None);
        assert_eq!(without.encode(), b"V 5\nAlice");
        assert_eq!(without.encode_with_tag(4), b"V 5 4\nAlice");

        let with = Response::Touched(Bytes::from_static(b"Alice"), Some(Duration::from_secs(60)));
        assert_eq!(with.encode(), b"V 5 60\nAlice");
        assert_eq!(with.encode_with_tag(4), b"V 5 60 4\nAlice");

        let sub_second = Response::Touched(
            Bytes::from_static(b"Alice"),
            Some(Duration::from_millis(1500)),
        );
        assert_eq!(sub_second.encode(), b"V 5 2\nAlice");
    }

    #[test]
    fn encodes_not_numeric_response() {
        assert_eq!(Response::NotNumeric.encode(), b"T\n");
        assert_eq!(Response::NotNumeric.encode_with_tag(2), b"T 2\n");
    }

    #[test]
    fn encodes_tagged_fixed_responses_with_the_echoed_tag() {
        assert_eq!(Response::Stored.encode_with_tag(7), b"S 7\n");
        assert_eq!(Response::Deleted.encode_with_tag(0), b"D 0\n");
        assert_eq!(Response::NotFound.encode_with_tag(42), b"N 42\n");
        assert_eq!(
            Response::WrongNode.encode_with_tag(u32::MAX),
            b"W 4294967295\n"
        );
    }

    #[test]
    fn encodes_tagged_value_response_with_the_tag_after_the_length() {
        let response = Response::Value(Bytes::from_static(b"Alice"));

        assert_eq!(response.encode_with_tag(9), b"V 5 9\nAlice");
    }

    #[test]
    fn encodes_tagged_identity_replies() {
        assert_eq!(Response::AuthOk.encode_identity_tagged(), b"OnT\n");
        assert_eq!(Response::Unauthorized.encode_identity_tagged(), b"EnT\n");
    }
}

/// Kani proof harnesses (`cargo kani --bin nanocached-node`).
#[cfg(kani)]
mod verification {
    use super::*;

    /// `ttl_wire_seconds` is the TTL rounded up to whole seconds, for every
    /// `Duration` whose rounding fits a `u64`: the whole seconds when there
    /// is no fraction, one more when there is, and zero only for zero.
    #[kani::proof]
    fn ttl_wire_seconds_rounds_up() {
        let ttl = Duration::new(kani::any(), kani::any_where(|n: &u32| *n < 1_000_000_000));
        kani::assume(ttl.as_secs() < u64::MAX || ttl.subsec_nanos() == 0);
        let seconds = ttl_wire_seconds(ttl);
        if ttl.subsec_nanos() == 0 {
            assert_eq!(seconds, ttl.as_secs());
        } else {
            assert_eq!(seconds - 1, ttl.as_secs());
        }
        assert_eq!(seconds == 0, ttl.is_zero());
    }
}
