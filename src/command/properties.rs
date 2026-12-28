use super::*;
use proptest::prelude::*;
use proptest::test_runner::{Config, RngSeed};

pub(crate) fn config() -> Config {
    let mut config = Config::default();
    if std::env::var_os("PROPTEST_RNG_SEED").is_none() {
        config.rng_seed = RngSeed::Fixed(0);
    }
    config.failure_persistence = None;
    config
}

#[derive(Debug)]
struct Frame {
    command: Command,
    uppercase: bool,
    tag: u32,
}

fn carries_tag(command: &Command) -> bool {
    !matches!(
        command,
        Command::Auth { .. }
            | Command::CancelMigration { .. }
            | Command::CloseJoinWindow { .. }
            | Command::NameHandoffSender { .. }
            | Command::Migrate { .. }
    )
}

fn header(fields: &[String], tag: Option<u32>) -> Vec<u8> {
    let mut line = fields.join(" ");
    if let Some(tag) = tag {
        line.push_str(&format!(" {tag}"));
    }
    line.push('\n');
    line.into_bytes()
}

fn optional_ttl(fields: &mut Vec<String>, ttl: &Option<Duration>) {
    if let Some(ttl) = ttl {
        fields.push(ttl.as_secs().to_string());
    }
}

fn hex(digest: &[u8; 16]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn encode(frame: &Frame, tagged: bool) -> Vec<u8> {
    let tag = (tagged && carries_tag(&frame.command)).then_some(frame.tag);
    let len = |bytes: &[u8]| bytes.len().to_string();
    let mut body: Vec<u8> = Vec::new();
    let mut fields: Vec<String>;

    match &frame.command {
        Command::Auth {
            secret,
            tagging,
            retry_capable,
        } => {
            fields = vec!["A".into(), len(secret)];
            if *tagging {
                fields.push("T".into());
            }
            if *retry_capable {
                fields.push("R".into());
            }
            body.extend_from_slice(secret);
        }
        Command::Get { key } | Command::Delete { key } => {
            let get = matches!(frame.command, Command::Get { .. });
            fields = if frame.uppercase && key.namespace.is_empty() {
                vec![if get { "G" } else { "D" }.into(), len(&key.name)]
            } else {
                vec![
                    if get { "g" } else { "d" }.into(),
                    len(&key.namespace),
                    len(&key.name),
                ]
            };
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
        }
        Command::HandoffDelete { key, token } => {
            fields = vec![
                "u".into(),
                len(&key.namespace),
                len(&key.name),
                len(token.as_bytes()),
            ];
            body.extend_from_slice(token.as_bytes());
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
        }
        Command::MultiGet { namespace, keys } => {
            fields = vec!["m".into(), len(namespace), keys.len().to_string()];
            fields.extend(keys.iter().map(|key| len(key)));
            body.extend_from_slice(namespace);
            keys.iter().for_each(|key| body.extend_from_slice(key));
        }
        Command::MultiTouch {
            namespace,
            keys,
            ttl,
            get,
        } => {
            fields = vec!["y".into(), len(namespace), keys.len().to_string()];
            fields.extend(keys.iter().map(|key| len(key)));
            optional_ttl(&mut fields, ttl);
            if *get {
                fields.push("G".into());
            }
            body.extend_from_slice(namespace);
            keys.iter().for_each(|key| body.extend_from_slice(key));
        }
        Command::MultiSet {
            namespace,
            keys,
            values,
            ttl,
        } => {
            fields = vec!["o".into(), len(namespace), keys.len().to_string()];
            body.extend_from_slice(namespace);
            for (key, value) in keys.iter().zip(values) {
                fields.push(len(key));
                fields.push(len(value));
                body.extend_from_slice(key);
                body.extend_from_slice(value);
            }
            optional_ttl(&mut fields, ttl);
        }
        Command::Incr { key, delta } => {
            fields = vec![
                "i".into(),
                len(&key.namespace),
                len(&key.name),
                delta.to_string(),
            ];
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
        }
        Command::CasSet {
            key,
            condition,
            value,
            ttl,
        } => {
            let condition = match condition {
                CasCondition::Absent => "A".into(),
                CasCondition::Present => "P".into(),
                CasCondition::Digest(digest) => hex(digest),
            };
            fields = vec![
                "k".into(),
                len(&key.namespace),
                len(&key.name),
                len(value),
                condition,
            ];
            optional_ttl(&mut fields, ttl);
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
            body.extend_from_slice(value);
        }
        Command::CasDelete {
            key,
            expected_digest,
        } => {
            fields = vec![
                "x".into(),
                len(&key.namespace),
                len(&key.name),
                hex(expected_digest),
            ];
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
        }
        Command::Touch { key, ttl, get } => {
            fields = vec!["t".into(), len(&key.namespace), len(&key.name)];
            optional_ttl(&mut fields, ttl);
            if *get {
                fields.push("G".into());
            }
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
        }
        Command::Clear { namespace } => {
            fields = vec!["c".into(), len(namespace)];
            body.extend_from_slice(namespace);
        }
        Command::ClearAll => fields = vec!["F".into()],
        Command::HandoffClear {
            all,
            namespace,
            token,
        } => {
            fields = vec!["f".into(), len(namespace), len(token.as_bytes())];
            if *all {
                fields.push("A".into());
            }
            body.extend_from_slice(token.as_bytes());
            body.extend_from_slice(namespace);
        }
        Command::Set { key, value, ttl } => {
            fields = if frame.uppercase && key.namespace.is_empty() {
                vec!["S".into(), len(&key.name), len(value)]
            } else {
                vec!["s".into(), len(&key.namespace), len(&key.name), len(value)]
            };
            optional_ttl(&mut fields, ttl);
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
            body.extend_from_slice(value);
        }
        Command::HandoffSet {
            key,
            value,
            ttl,
            if_absent,
            token,
            ..
        } => {
            fields = vec![
                "U".into(),
                len(&key.namespace),
                len(&key.name),
                len(value),
                len(token.as_bytes()),
            ];
            optional_ttl(&mut fields, ttl);
            if *if_absent {
                fields.push("A".into());
            }
            body.extend_from_slice(token.as_bytes());
            body.extend_from_slice(&key.namespace);
            body.extend_from_slice(&key.name);
            body.extend_from_slice(value);
        }
        Command::CancelMigration {
            token,
            joining_name,
        }
        | Command::CloseJoinWindow {
            token,
            joining_name,
        } => {
            let letter = if matches!(frame.command, Command::CancelMigration { .. }) {
                "X"
            } else {
                "K"
            };
            fields = vec![
                letter.into(),
                len(joining_name.as_bytes()),
                len(token.as_bytes()),
            ];
            body.extend_from_slice(token.as_bytes());
            body.extend_from_slice(joining_name.as_bytes());
        }
        Command::NameHandoffSender { name } => {
            fields = vec!["I".into(), len(name.as_bytes())];
            body.extend_from_slice(name.as_bytes());
        }
        Command::Migrate {
            token,
            joining_name,
            joining_addr,
            joining_token,
            joined,
            replication,
            generation,
        } => {
            fields = vec![
                "M".into(),
                len(joining_name.as_bytes()),
                len(joining_addr.as_bytes()),
                len(joining_token.as_bytes()),
                joined.len().to_string(),
                replication.to_string(),
                len(token.as_bytes()),
            ];
            if let Some(generation) = generation {
                fields.push(generation.to_string());
            }
            for field in [token, joining_name, joining_addr, joining_token] {
                body.extend_from_slice(field.as_bytes());
            }
            for (name, addr) in joined {
                body.extend_from_slice(
                    format!("{} {}\n{name}{addr}", name.len(), addr.len()).as_bytes(),
                );
            }
        }
        other => unreachable!("no wire form is generated for {other:?}"),
    }

    let mut frame_bytes = header(&fields, tag);
    frame_bytes.extend_from_slice(&body);
    frame_bytes
}

fn bytes_of(range: std::ops::Range<usize>) -> impl Strategy<Value = Bytes> {
    prop::collection::vec(
        prop_oneof![4 => any::<u8>(), 1 => Just(b' '), 1 => Just(b'\n')],
        range,
    )
    .prop_map(Bytes::from)
}

fn text() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop_oneof![4 => any::<char>(), 1 => Just(' '), 1 => Just('\n')],
        1..6,
    )
    .prop_map(String::from_iter)
}

fn key() -> impl Strategy<Value = Key> {
    (bytes_of(0..4), bytes_of(1..6)).prop_map(|(namespace, name)| Key::new(namespace, name))
}

fn ttl() -> impl Strategy<Value = Option<Duration>> {
    prop::option::of(any::<u32>().prop_map(|seconds| Duration::from_secs(seconds.into())))
}

fn condition() -> impl Strategy<Value = CasCondition> {
    prop_oneof![
        Just(CasCondition::Absent),
        Just(CasCondition::Present),
        any::<[u8; 16]>().prop_map(CasCondition::Digest),
    ]
}

fn command() -> impl Strategy<Value = Command> {
    prop_oneof![
        (bytes_of(1..8), any::<bool>(), any::<bool>()).prop_map(
            |(secret, tagging, retry_capable)| Command::Auth {
                secret,
                tagging,
                retry_capable,
            }
        ),
        key().prop_map(|key| Command::Get { key }),
        key().prop_map(|key| Command::Delete { key }),
        (key(), text()).prop_map(|(key, token)| Command::HandoffDelete { key, token }),
        (bytes_of(0..4), prop::collection::vec(bytes_of(1..5), 1..5))
            .prop_map(|(namespace, keys)| Command::MultiGet { namespace, keys }),
        (
            bytes_of(0..4),
            prop::collection::vec(bytes_of(1..5), 1..5),
            ttl(),
            any::<bool>()
        )
            .prop_map(|(namespace, keys, ttl, get)| Command::MultiTouch {
                namespace,
                keys,
                ttl,
                get,
            }),
        (
            bytes_of(0..4),
            prop::collection::vec((bytes_of(1..5), bytes_of(0..5)), 1..5),
            ttl()
        )
            .prop_map(|(namespace, pairs, ttl)| {
                let (keys, values) = pairs.into_iter().unzip();
                Command::MultiSet {
                    namespace,
                    keys,
                    values,
                    ttl,
                }
            }),
        (key(), any::<i64>()).prop_map(|(key, delta)| Command::Incr { key, delta }),
        (key(), condition(), bytes_of(0..6), ttl()).prop_map(|(key, condition, value, ttl)| {
            Command::CasSet {
                key,
                condition,
                value,
                ttl,
            }
        }),
        (key(), any::<[u8; 16]>()).prop_map(|(key, expected_digest)| Command::CasDelete {
            key,
            expected_digest,
        }),
        (key(), ttl(), any::<bool>()).prop_map(|(key, ttl, get)| Command::Touch { key, ttl, get }),
        bytes_of(0..4).prop_map(|namespace| Command::Clear { namespace }),
        Just(()).prop_map(|()| Command::ClearAll),
        (bytes_of(0..4), text(), any::<bool>()).prop_map(|(namespace, token, all)| {
            Command::HandoffClear {
                all,
                namespace: if all { Bytes::new() } else { namespace },
                token,
            }
        }),
        (key(), bytes_of(0..6), ttl()).prop_map(|(key, value, ttl)| Command::Set {
            key,
            value,
            ttl
        }),
        (key(), bytes_of(0..6), ttl(), any::<bool>(), text()).prop_map(
            |(key, value, ttl, if_absent, token)| Command::HandoffSet {
                key,
                value,
                ttl,
                if_absent,
                token,
                ahead_of_ring: false,
            }
        ),
        (text(), text()).prop_map(|(token, joining_name)| Command::CancelMigration {
            token,
            joining_name,
        }),
        (text(), text()).prop_map(|(token, joining_name)| Command::CloseJoinWindow {
            token,
            joining_name,
        }),
        text().prop_map(|name| Command::NameHandoffSender { name }),
        (
            (text(), text(), text(), text()),
            prop::collection::vec((text(), text()), 0..4),
            1usize..8,
            prop::option::of(any::<u64>()),
        )
            .prop_map(
                |(
                    (token, joining_name, joining_addr, joining_token),
                    joined,
                    replication,
                    generation,
                )| {
                    Command::Migrate {
                        token,
                        joining_name,
                        joining_addr,
                        joining_token,
                        joined,
                        replication,
                        generation,
                    }
                }
            ),
    ]
}

fn frame() -> impl Strategy<Value = Frame> {
    (command(), any::<bool>(), any::<u32>()).prop_map(|(command, uppercase, tag)| Frame {
        command,
        uppercase,
        tag,
    })
}

fn chunked(bytes: &[u8], sizes: &[usize]) -> Vec<Vec<u8>> {
    let mut chunks = Vec::new();
    let mut rest = bytes;
    for size in sizes.iter().cycle() {
        if rest.is_empty() {
            break;
        }
        let (chunk, tail) = rest.split_at((*size).min(rest.len()));
        chunks.push(chunk.to_vec());
        rest = tail;
    }
    chunks
}

fn chunk_sizes() -> impl Strategy<Value = Vec<usize>> {
    prop_oneof![
        1 => Just(vec![1]),
        3 => (prop::collection::vec(0usize..12, 0..7), 1usize..12).prop_map(|(mut sizes, last)| {
            sizes.push(last);
            sizes
        }),
    ]
}

type Parsed = Result<(Command, Option<u32>), ParseError>;

fn multi_key_charge(command: &Command) -> Option<(usize, bool)> {
    match command {
        Command::MultiGet { keys, .. } | Command::MultiTouch { keys, .. } => {
            Some((keys.len(), false))
        }
        Command::MultiSet { keys, .. } => Some((keys.len(), true)),
        _ => None,
    }
}

fn parse_as_the_read_loop_does(
    input: &mut BytesMut,
    tagged: bool,
    progress: &mut MigrateProgress,
) -> Parsed {
    let before = input.len();
    let mut charge = None;
    let mut parsed = parse_resumable(input, tagged, progress, false);
    if let Err(ParseError::ChargeRequired {
        keys,
        values,
        frame_len,
    }) = parsed
    {
        assert_eq!(input.len(), before, "ChargeRequired consumed bytes");
        charge = Some((keys, values, frame_len));
        parsed = parse_resumable(input, tagged, progress, true);
    }
    match &parsed {
        Err(ParseError::Incomplete) => assert_eq!(input.len(), before, "Incomplete consumed bytes"),
        Ok((command, _)) => {
            let consumed = before - input.len();
            assert!(consumed > 0, "a parsed command consumed nothing");
            assert_eq!(
                charge.map(|(keys, values, frame_len)| ((keys, values), frame_len)),
                multi_key_charge(command).map(|charge| (charge, consumed)),
                "the charge asked for does not match the frame parsed"
            );
        }
        Err(_) => {}
    }
    parsed
}

fn feed_as_a_connection(
    chunks: &[Vec<u8>],
    tagged: bool,
) -> (Vec<(Command, Option<u32>)>, Option<ParseError>) {
    let mut input = BytesMut::new();
    let mut progress = MigrateProgress::default();
    let mut parsed = Vec::new();

    for chunk in chunks {
        input.extend_from_slice(chunk);
        loop {
            let mut fresh_input = input.clone();
            let fresh = parse_as_the_read_loop_does(
                &mut fresh_input,
                tagged,
                &mut MigrateProgress::default(),
            );
            let resumed = parse_as_the_read_loop_does(&mut input, tagged, &mut progress);
            assert_eq!(resumed, fresh, "carried progress changed the parse");
            assert_eq!(
                input, fresh_input,
                "carried progress changed what was consumed"
            );

            match resumed {
                Ok(command) => parsed.push(command),
                Err(ParseError::Incomplete) => break,
                Err(error) => return (parsed, Some(error)),
            }
        }
    }
    (parsed, None)
}

fn expected_tag(frame: &Frame, tagged: bool) -> Option<u32> {
    (tagged && carries_tag(&frame.command)).then_some(frame.tag)
}

fn mutate(mut bytes: Vec<u8>, edits: &[(usize, u8, u8)]) -> Vec<u8> {
    const INTERESTING: &[u8] = b" \n0912AGTRz\xff";
    for &(at, kind, byte) in edits {
        if bytes.is_empty() {
            break;
        }
        let at = at % bytes.len();
        let byte = if byte % 2 == 0 {
            INTERESTING[usize::from(byte / 2) % INTERESTING.len()]
        } else {
            byte
        };
        match kind % 4 {
            0 => bytes[at] = byte,
            1 => {
                bytes.remove(at);
            }
            2 => bytes.insert(at, byte),
            _ => bytes.truncate(at),
        }
    }
    bytes
}

#[test]
fn the_encoder_writes_the_frames_the_parser_tests_spell_out() {
    let cases: [(Command, bool, Option<u32>, &[u8]); 7] = [
        (
            Command::Auth {
                secret: Bytes::from_static(b"secret"),
                tagging: true,
                retry_capable: true,
            },
            false,
            None,
            b"A 6 T R\nsecret",
        ),
        (
            Command::Get {
                key: Key::new(Bytes::from_static(b"users"), Bytes::from_static(b"name")),
            },
            false,
            Some(7),
            b"g 5 4 7\nusersname",
        ),
        (
            Command::CasSet {
                key: Key::unnamespaced(Bytes::from_static(b"name")),
                condition: CasCondition::Absent,
                value: Bytes::from_static(b"Bob"),
                ttl: Some(Duration::from_secs(30)),
            },
            false,
            Some(7),
            b"k 0 4 3 A 30 7\nnameBob",
        ),
        (
            Command::MultiGet {
                namespace: Bytes::from_static(b"ns"),
                keys: vec![Bytes::from_static(b"x"), Bytes::from_static(b"yz")],
            },
            false,
            Some(9),
            b"m 2 2 1 2 9\nnsxyz",
        ),
        (
            Command::CloseJoinWindow {
                token: "tok-c".into(),
                joining_name: "node-c".into(),
            },
            false,
            None,
            b"K 6 5\ntok-cnode-c",
        ),
        (
            Command::NameHandoffSender {
                name: "node-c".into(),
            },
            false,
            None,
            b"I 6\nnode-c",
        ),
        (
            Command::Migrate {
                token: "tok-b".into(),
                joining_name: "node-b".into(),
                joining_addr: "127.0.0.1:8357".into(),
                joining_token: "tok-j".into(),
                joined: vec![],
                replication: 2,
                generation: Some(7),
            },
            false,
            None,
            b"M 6 14 5 0 2 5 7\ntok-bnode-b127.0.0.1:8357tok-j",
        ),
    ];

    for (command, uppercase, tag, wire) in cases {
        let frame = Frame {
            command,
            uppercase,
            tag: tag.unwrap_or(0),
        };
        assert_eq!(
            String::from_utf8_lossy(&encode(&frame, tag.is_some())),
            String::from_utf8_lossy(wire),
        );
    }
}

fn long_header_frame() -> impl Strategy<Value = Frame> {
    (
        bytes_of(0..4),
        prop::collection::vec(bytes_of(1..3), 100..300),
        any::<u32>(),
    )
        .prop_map(|(namespace, keys, tag)| Frame {
            command: Command::MultiGet { namespace, keys },
            uppercase: false,
            tag,
        })
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn a_header_trickled_in_one_byte_at_a_time_is_scanned_once(
        frame in long_header_frame(),
        tagged in any::<bool>(),
    ) {
        let wire = encode(&frame, tagged);
        let mut input = BytesMut::new();
        let mut progress = MigrateProgress::default();
        reset_lf_scan_counter();
        for byte in &wire {
            input.extend_from_slice(&[*byte]);
            let _ = parse_as_the_read_loop_does(&mut input, tagged, &mut progress);
        }
        prop_assert!(input.is_empty());
        prop_assert!(
            lf_scan_bytes() <= 2 * wire.len(),
            "{} bytes scanned for a frame of {}",
            lf_scan_bytes(),
            wire.len()
        );
    }

    #[test]
    fn frames_parse_back_to_the_commands_they_encode_however_they_are_chunked(
        frames in prop::collection::vec(frame(), 1..6),
        tagged in any::<bool>(),
        sizes in chunk_sizes(),
    ) {
        let stream: Vec<u8> = frames.iter().flat_map(|frame| encode(frame, tagged)).collect();
        let (parsed, error) = feed_as_a_connection(&chunked(&stream, &sizes), tagged);

        prop_assert_eq!(error, None);
        prop_assert_eq!(parsed.len(), frames.len());
        for ((command, tag), frame) in parsed.iter().zip(&frames) {
            prop_assert_eq!(command, &frame.command);
            prop_assert_eq!(*tag, expected_tag(frame, tagged));
        }
    }

    #[test]
    fn every_strict_prefix_of_a_frame_is_incomplete(frame in frame(), tagged in any::<bool>()) {
        let wire = encode(&frame, tagged);
        for end in 0..wire.len() {
            let mut input = BytesMut::from(&wire[..end]);
            let parsed = parse_resumable(&mut input, tagged, &mut MigrateProgress::default(), false);
            prop_assert_eq!(parsed, Err(ParseError::Incomplete), "prefix of {} bytes", end);
        }
    }

    #[test]
    fn chunking_never_changes_what_a_damaged_stream_parses_to(
        frames in prop::collection::vec(frame(), 1..5),
        tagged in any::<bool>(),
        edits in prop::collection::vec((any::<usize>(), any::<u8>(), any::<u8>()), 0..4),
        sizes in chunk_sizes(),
    ) {
        let stream: Vec<u8> = frames.iter().flat_map(|frame| encode(frame, tagged)).collect();
        let stream = mutate(stream, &edits);

        prop_assert_eq!(feed_as_a_connection(&chunked(&stream, &sizes), tagged), feed_as_a_connection(&[stream], tagged));
    }

    #[test]
    fn chunking_never_changes_what_arbitrary_bytes_parse_to(
        stream in prop::collection::vec(any::<u8>(), 0..64),
        tagged in any::<bool>(),
        sizes in chunk_sizes(),
    ) {
        prop_assert_eq!(feed_as_a_connection(&chunked(&stream, &sizes), tagged), feed_as_a_connection(&[stream], tagged));
    }
}
