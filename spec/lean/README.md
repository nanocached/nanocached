# Lean proofs

Lean 4 proofs, with Mathlib, of properties that hold for any number of nodes
or inputs, where Kani and TLC check only within their bounds. They are proofs
about models written in Lean, not about the Rust code; where a model computes
what the code computes, a vectors file ties the two together.

## Running

With [elan](https://github.com/leanprover/elan) installed (it reads
`lean-toolchain`), from this directory:

```sh
lake exe cache get Mathlib.Data.List.Lex Mathlib.Data.List.Sort Mathlib.Order.Prod.Lex.Basic
lake build
lake exe hrw-vectors | diff hrw-vectors.tsv -
lake exe proxy-order-states 1 2 | diff proxy-order-states.txt -
```

`cache get` with module names fetches the prebuilt Mathlib modules these
files import and their dependencies (about 1 GB under `.lake/`); a module
imported later and not named there is built from source instead. CI runs
the same every night, for a release, and on every pull request that changes
`spec/lean`. Warnings are errors, so a proof left as `sorry` fails
the build.

## What is proved

`Nanocached/Hrw.lean` models rendezvous hashing as `src/hash_ring.rs` and the
proxy's `RingView` compute it: the same FNV-1a, namespace prefix and fmix64 on
`UInt64`, and the owners as the nodes sorted by score, highest first, ties
toward the smaller name, then the first `replicas` of them. For any roster:

| Theorem | Statement |
|---|---|
| `owners_perm` | the owners do not depend on the order of the roster |
| `owners_of_join` | when a node joins and is not among a key's owners, the owners do not change; when it is, the other owners keep their order and are a prefix of the old owners |
| `join_moves_only_keys_it_owns` | a key whose owner set changes on a join has the joining node among its new owners |
| `join_displaces_at_most_one` | a join displaces at most one of a key's old owners |
| `owners_of_leave` | for a roster without duplicates, when a node leaves and was not among a key's owners, the owners do not change; when it was, the other owners keep their order and are a prefix of the new owners |

The join theorems put the joining node at the head of the roster; by
`owners_perm` that is the same as anywhere in it.

`hrw-vectors` prints the model's owners for a fixed set of rosters,
replication factors, namespaces and keys. `hrw-vectors.tsv` is its output;
the unit tests `hash_ring::tests::owners_match_the_lean_model_vectors` (node)
and `tests::owners_match_the_lean_model_vectors` (proxy) check the code
against it, and CI checks that the model still prints it. The model keeps a
repeated name where `HashRing::new` drops it, so the two agree on rosters
without duplicates, which is all the vectors hold. The vectors do not reach a
tie between scores, a namespace of 256 bytes or more, or bytes outside ASCII.

`Nanocached/Parser.lean` models how the node's `parse_resumable`
(`src/command.rs`) resumes a frame that arrives in pieces. It mirrors the four
things that carry progress between calls:
- the header line's `\n` scan (`line_end`, `line_scanned_to`);
- the end of any frame but `M` once its header is parsed (`frame_end`), with
  the key count of an `m`/`o`/`y` frame (`multi_key`): a buffer that stops
  short of the end is incomplete, and an `m`/`o`/`y` frame not yet charged asks
  for its charge, without the header being read again;
- the scan of an `M` frame's roster (`roster`): the parsed header, used in
  place of reading it again, and how far the entries got (`cursor`,
  `entries_done`);
- the reset after anything but `Incomplete` or `ChargeRequired`.

What a header line means and where a roster entry ends are parameters: a
header names a fixed-length frame, a multi-key frame, an `M` frame or an
invalid one. Two assumptions are made about where an entry ends, and they are
assumptions about the code (`next_joined_entry`), checked by reading it, not
proved:
- `EntryStable`: an entry fully buffered ends at the same place once more
  bytes are appended;
- `EntryPrefix`: an entry that ends at `e` in a longer buffer ends at `e` in a
  shorter one that holds it, and is incomplete in one that does not.

| Theorem | Statement |
|---|---|
| `resumable_parse_matches_one_shot` | for any first chunk, any chunks appended after it and any `charged` flag on each call, every call answers what parsing the bytes buffered so far at once answers |
| `parseResumable_fresh` | a call with fresh progress answers the same as parsing at once |
| `oneShot_prefix` | a buffer shorter than the frame the longer buffer parses (or asks a charge for) is `Incomplete` |
| `oneShot_extend` | once a frame is parsed (or asks a charge), appending bytes does not change the answer |

Together: a read loop that appends what it reads and calls again after
`Incomplete` answers `Incomplete` until the whole frame is buffered, and then
what parsing the frame at once answers, however the frame was split.

Not modelled:
- the command grammar (the header's fields and tags, the checked sums that
  reject an overflowing length, decoding an `M` frame's fields): the model
  reports `parsed` where the code can still answer an error about what the
  frame says;
- the read loop in `src/server.rs`: that it only appends to the buffer between
  calls, and keeps `tagged` the same, is the theorems' premise.

Kani checks the code's header-line scan up to 6 bytes; these theorems are about
the model, at any length.

`Nanocached/ProxyOrder/Model.lean` transcribes `spec/tla/ProxyOrder.tla`, the
order of one proxy connection's requests, as a function from a state and an
action to the next state. It fixes every fix flag to `TRUE`, as
`proxy_order.cfg` does, leaves the displaceable owners and whether the client
drains as parameters, and puts no bound on the number of requests. Where the
TLA+ model gives a request's `waits` and `after` as sets, the transcription
holds at most one earlier request. `proxy-order-states` explores the
transcription breadth first with `MaxReqs` requests and prints how many
distinct states it reaches; `proxy-order-states.txt` records the counts TLC
reported for `proxy_order.cfg` with `MaxReqs` set to 1 and 2, and at
`MaxReqs = 3` both reached 1,530,742. CI checks the transcription against
that record, so it catches a change to the Lean model; a change to
`ProxyOrder.tla` needs the counts taken from TLC again by hand.

`Nanocached/ProxyOrder/InOrder.lean` proves, for every state reachable in any
number of steps:

| Theorem | Statement |
|---|---|
| `reachable_invariant` | the inductive invariant `Invariant` holds |
| `in_order` | `InOrder`: if a write ever landed on a node below the last write it applied, one of the two was a retry |
| `next_apply_in_order` | a non-retry write at the head of a node's queue is not below the last write the node applied, unless that write was a retry |

TLC checks `InOrder` with at most 3 requests; these theorems hold for any
number. `HeldOnlyToEnqueue` and `NoneLeftWaiting` are not proved here; TLC
still checks them within its bound.
