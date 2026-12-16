use super::*;
use crate::command::properties::config;
use proptest::prelude::*;

fn spec_key_hash(key: &Key) -> u64 {
    let mut input = Vec::new();
    if !key.namespace.is_empty() {
        input.extend_from_slice(&(key.namespace.len() as u32).to_be_bytes());
        input.extend_from_slice(&key.namespace);
    }
    input.extend_from_slice(&key.name);
    input.iter().fold(FNV_OFFSET_BASIS, |hash, &byte| {
        (hash ^ byte as u64).wrapping_mul(FNV_PRIME)
    })
}

fn spec_owners(members: &[String], key: &Key, replicas: usize) -> Vec<String> {
    let mut distinct: Vec<&String> = Vec::new();
    for member in members {
        if !distinct.contains(&member) {
            distinct.push(member);
        }
    }
    let key_hash = spec_key_hash(key);
    let mut scored: Vec<(u64, &String)> = distinct
        .into_iter()
        .map(|member| (fmix64(fnv1a(member.as_bytes()) ^ key_hash), member))
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    scored
        .into_iter()
        .take(replicas)
        .map(|(_, member)| member.clone())
        .collect()
}

fn owned(owners: Vec<&str>) -> Vec<String> {
    owners.into_iter().map(str::to_string).collect()
}

fn member() -> impl Strategy<Value = String> {
    "[a-d]{0,2}"
}

fn members() -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(member(), 0..12)
}

fn distinct_members() -> impl Strategy<Value = Vec<String>> {
    prop::collection::btree_set("[a-h]{1,2}", 1..12)
        .prop_map(|set| set.into_iter().collect::<Vec<_>>())
        .prop_shuffle()
}

fn two_orders() -> impl Strategy<Value = (Vec<String>, Vec<String>)> {
    distinct_members()
        .prop_flat_map(|members| (Just(members.clone()), Just(members).prop_shuffle()))
}

fn key() -> impl Strategy<Value = Key> {
    (
        prop::collection::vec(any::<u8>(), 0..6),
        prop::collection::vec(any::<u8>(), 0..10),
    )
        .prop_map(|(namespace, name)| Key::new(Bytes::from(namespace), Bytes::from(name)))
}

fn keys() -> impl Strategy<Value = Vec<Key>> {
    prop::collection::vec(key(), 1..24)
}

#[derive(Debug, Clone)]
enum Namespace {
    Shared(usize),
    Copied(usize),
    Prefix(usize, usize),
}

fn namespace_choice() -> impl Strategy<Value = Namespace> {
    prop_oneof![
        (0..3usize).prop_map(Namespace::Shared),
        (0..3usize).prop_map(Namespace::Copied),
        (0..3usize, 0..6usize).prop_map(|(index, length)| Namespace::Prefix(index, length)),
    ]
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn owners_are_the_top_scores_of_the_distinct_members(
        members in members(),
        keys in keys(),
        replicas in 0..14usize,
    ) {
        let ring = HashRing::new(members.clone());
        for key in &keys {
            let owners = ring.owners(key, replicas);
            prop_assert_eq!(owned(owners.clone()), spec_owners(&members, key, replicas));
            prop_assert_eq!(&owned(owners.clone()), &owned(ring.owners_hashed(KeyHash::of(key), replicas)));
            for name in members.iter().map(String::as_str).chain(["zz"]) {
                prop_assert_eq!(
                    ring.is_owner(key, name, replicas),
                    owners.contains(&name),
                    "name {:?}, owners {:?}", name, owners
                );
            }
            if !members.is_empty() {
                prop_assert_eq!(ring.route(key), &spec_owners(&members, key, 1)[0]);
            }
        }
    }

    #[test]
    fn construction_order_and_repeats_do_not_move_any_key(
        (members, reordered) in two_orders(),
        repeats in prop::collection::vec(any::<prop::sample::Index>(), 0..6),
        keys in keys(),
        replicas in 0..14usize,
    ) {
        let mut noisy = reordered;
        for repeat in &repeats {
            noisy.push(repeat.get(&members).clone());
        }
        let ring = HashRing::new(members);
        let other = HashRing::new(noisy);
        for key in &keys {
            prop_assert_eq!(ring.owners(key, replicas), other.owners(key, replicas));
        }
    }

    #[test]
    fn fewer_replicas_are_a_prefix_of_more(
        members in members(),
        keys in keys(),
        replicas in 0..14usize,
    ) {
        let ring = HashRing::new(members);
        for key in &keys {
            let more = ring.owners(key, replicas + 1);
            let fewer = ring.owners(key, replicas);
            prop_assert_eq!(&more[..fewer.len()], &fewer[..]);
            prop_assert_eq!(fewer.len(), replicas.min(ring.nodes().len()));
        }
    }

    #[test]
    fn a_join_displaces_at_most_the_last_owner_and_only_beyond_replication(
        members in distinct_members(),
        joiner in "[i-k]{1,2}",
        keys in keys(),
        replicas in 1..6usize,
    ) {
        let before = HashRing::new(members.clone());
        let after = HashRing::new([members, vec![joiner.clone()]].concat());
        for key in &keys {
            let old = before.owners(key, replicas);
            let new = after.owners(key, replicas);
            let everyone_after = after.owners(key, usize::MAX);
            let survivors: Vec<&str> = everyone_after.iter().copied().filter(|node| *node != joiner).collect();
            prop_assert_eq!(&survivors, &before.owners(key, usize::MAX));

            if !new.contains(&joiner.as_str()) {
                prop_assert_eq!(&new, &old);
                continue;
            }
            let kept: Vec<&str> = new.iter().copied().filter(|node| *node != joiner).collect();
            prop_assert_eq!(&kept[..], &old[..kept.len()]);
            let displaced = &old[kept.len()..];
            prop_assert!(displaced.len() <= 1);
            prop_assert_eq!(
                displaced.len() == 1,
                after.nodes().len() > replicas,
                "old {:?}, new {:?}", old, new
            );
            for node in displaced {
                prop_assert!(!after.is_owner(key, node, replicas));
                prop_assert!(before.is_owner(key, node, replicas));
            }
        }
    }

    #[test]
    fn a_leave_promotes_at_most_the_next_ranked_node(
        members in distinct_members(),
        leaver in any::<prop::sample::Index>(),
        keys in keys(),
        replicas in 1..6usize,
    ) {
        let leaver = leaver.get(&members).clone();
        let before = HashRing::new(members.clone());
        let after = HashRing::new(members.into_iter().filter(|node| *node != leaver).collect());
        for key in &keys {
            let expected: Vec<&str> = before
                .owners(key, replicas + 1)
                .into_iter()
                .filter(|node| *node != leaver)
                .take(replicas)
                .collect();
            prop_assert_eq!(after.owners(key, replicas), expected);
        }
    }

    #[test]
    fn the_key_hasher_always_gives_the_one_shot_hash(
        namespaces in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..6), 3),
        sequence in prop::collection::vec(
            (namespace_choice(), prop::collection::vec(any::<u8>(), 0..6)),
            1..32,
        ),
    ) {
        let namespaces: Vec<Bytes> = namespaces.into_iter().map(Bytes::from).collect();
        let mut hasher = KeyHasher::default();
        for (choice, name) in sequence {
            let namespace = match choice {
                Namespace::Shared(index) => namespaces[index].clone(),
                Namespace::Copied(index) => Bytes::copy_from_slice(&namespaces[index]),
                Namespace::Prefix(index, length) => {
                    let namespace = &namespaces[index];
                    namespace.slice(..length.min(namespace.len()))
                }
            };
            let key = Key::new(namespace, Bytes::from(name));
            prop_assert_eq!(KeyHash::of(&key).as_u64(), spec_key_hash(&key));
            prop_assert_eq!(hasher.hash(&key), KeyHash::of(&key));
        }
    }
}
