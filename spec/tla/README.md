# TLA+ models of the join handoff and of membership

`JoinHandoff.tla` models one key during a staged join: the key's old owners,
the joiner, one client writing one op at a time, the join's put-if-absent
transfer and each old owner's forward queue to the joiner.

`Membership.tla` models one key while the membership changes: discovery's
published members and each node's own view of them, joins (with abandon and
joining again), kills, heartbeat silences, evictions and nodes coming back, and
the re-replication pass a survivor runs after a departure. It leaves the join's
ordering to `JoinHandoff.tla`.

The header of each spec maps its actions to the code they stand for and lists
what is left out. A run that finds no violation means only that this model,
within its bounds, has none. It says nothing about the code paths the model leaves out, or about
places where the model and the code differ.

## Running

TLC from the `tla2tools.jar` of the v1.7.4 release of tlaplus/tlaplus
(Java 11 or later):

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -deadlock \
  -metadir /tmp/tlc-meta -config fixed_r2.cfg JoinHandoff.tla
```

`-deadlock` turns off the deadlock check: the model stops on purpose once the
client has made its last op. `-metadir` keeps TLC's state files out of the
tree.

`check.sh /path/to/tla2tools.jar` runs every configuration against the spec in
its Spec column and fails when an outcome differs from the Expected column
below, or when a configuration and this table do not match one to one. CI runs
it on every push.

## Trace validation

`MembershipTrace.tla` checks a run of the code against `Membership.tla`. The
tests in `src/sim/trace.rs` run a scenario on the simulation, record one
key's events as the nodes, discovery and the client see them (copies of the
key changing, members published and adopted, joins started, confirmed and
abandoned, writes and where they were forwarded or mirrored, kills,
silences), and ask TLC whether some behaviour of the model takes the same
steps in the same order. A trace no behaviour explains fails the test with
the first event left unexplained. The model closes a forwarding or mirroring
window in a step the trace does not name, so a forward or mirror missing
from the trace is explained by an early close; only one the model has
already closed fails.

```sh
TLA2TOOLS=/path/to/tla2tools.jar \
  cargo test --bin nanocached-node sim::trace:: -- --ignored
```

CI runs them on every push. Each scenario is aimed at a fix whose bug leaves a
trace the model cannot explain: an abandoned joiner joining again with the
copies of that attempt, a re-replication pass sending after its node was
evicted, a write forwarded to a joiner after the join was confirmed.

## Configurations

| Spec | Config | Expected | What it checks |
|---|---|---|---|
| `JoinHandoff` | `fixed_r1`, `fixed_r2` | no violation | all fixes in, R = 1 and R = 2, ops start only before the promotion (their legs may land after it) |
| `JoinHandoff` | `post_confirm_r1`, `post_confirm_r2` | no violation | the same, with writes by the old or the new list after the promotion |
| `JoinHandoff` | `bug_no_delete_tombstone` | `TransferCopyNotStale` violated | a transfer copy read before a delete lands after the forwarded delete |
| `JoinHandoff` | `bug_no_expiry_tombstone` | `TransferCopyNotStale` violated | the same with a touch to TTL 0 |
| `JoinHandoff` | `bug_sweep_before_confirm` | `AbandonKeepsCopies` violated | a dead copy swept at completion, then the join abandoned |
| `JoinHandoff` | `accepted_lagging_forward` | `JoinerHoldsFinalStrict` violated | accepted: a queued forward overwrites a newer direct write on the joiner |
| `JoinHandoff` | `accepted_swallowed_replica_w` | `JoinerHoldsFinal` violated | accepted: a replica leg refused with W is dropped, and another old owner's older forward lands last |
| `Membership` | `membership_fixed` | no violation | all fixes in: 3 members and a joiner, R = 2, up to 2 writes and 3 membership changes |
| `Membership` | `membership_bug_rejoin_keeps_copies` | `OwnersNotStale` violated | a joiner whose join was abandoned joins again with what that attempt handed it, and the put-if-absent transfer leaves the older copy |
| `Membership` | `membership_bug_pass_after_eviction` | `OwnersNotStale` violated | a re-replication pass keeps sending after discovery evicted its node, and brings back a key deleted on the remaining owner |
| `Membership` | `membership_accepted_swallowed_legs` | `WithSwallowedLegs` violated | accepted: a refused replica leg the refresh does not resolve leaves an owner with the older value |
| `Membership` | `membership_accepted_revived_copies` | `WithRevivedCopies` violated | accepted: a displaced copy a rewrite released, made an owner again by an eviction inside the reclaim grace, is served and handed on |
| `Membership` | `membership_orphaned_writes` | `WithOrphanedWrites` violated | not listed as accepted: a write acknowledged by a node discovery already evicted, before it learns so, reaches none of the published owners |
