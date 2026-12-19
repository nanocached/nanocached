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
```

`cache get` with module names fetches the prebuilt Mathlib modules these
files import and their dependencies (about 1 GB under `.lake/`); a module
imported later and not named there is built from source instead. CI runs
the same on every push. Warnings are errors, so a proof left as `sorry` fails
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
