# TLA+ models of a copy's lifecycle, of membership and of the proxy's order

`CopyLifecycle.tla` models one key while one membership change moves it, a
join or a decommission: the key's old owners, the node it moves to, one client
writing one op at a time, the join's put-if-absent transfer or the leaver's
drain, each old owner's forward queue, the fences that hold client writes
around the change, clears, tombstones, dead-copy marks and the sweep.

`Membership.tla` models one key while the membership changes: discovery's
published members and each node's own view of them, joins (with abandon and
joining again), kills, heartbeat silences, evictions and nodes coming back, and
the re-replication pass a survivor runs after a departure. It leaves the
ordering of one change's copies and forwards to `CopyLifecycle.tla`.

`ProxyOrder.tla` models one client connection to the proxy pipelining
requests on one key, and the key's owners: the per-connection order that
holds a later request behind an `i`/`k`/`x` result, an expiring touch or a
delete, an `i`/`k`/`x` sent inline behind earlier ones, a primary's `W` and
the request re-run over the refreshed ring, a replica's `W` and its
follow-up on the owner that ring adds, and the drain that stops the
connection on SIGTERM.

The header of each spec maps its actions to the code they stand for and lists
what is left out. A run that finds no violation means only that this model,
within its bounds, has none. It says nothing about the code paths the model leaves out, or about
places where the model and the code differ.

## Running

TLC from the `tla2tools.jar` of the v1.7.4 release of tlaplus/tlaplus
(Java 11 or later):

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -deadlock \
  -metadir /tmp/tlc-meta -config copy_join_r2.cfg CopyLifecycle.tla
```

`-deadlock` turns off the deadlock check: the model stops on purpose once the
client has made its last op. `-metadir` keeps TLC's state files out of the
tree.

`check.sh /path/to/tla2tools.jar` runs every configuration against the spec in
its Spec column and fails when an outcome differs from the Expected column
below, or when a configuration and this table do not match one to one. CI runs
it on every push to `main` and on every pull request that changes `spec/tla`.
TLC uses every core; `TLC_WORKERS=<count>` sets another number of worker
threads, and `TLC_JOBS=<count>` checks that many configurations at a time
(default 1).

## Trace validation

`MembershipTrace.tla` checks a run of the code against `Membership.tla`. The
tests in `src/sim/trace.rs` run a scenario on the simulation, record one key's
events as the nodes, discovery and the client see them (copies of the key
changing, members published and adopted, joins started, confirmed and
abandoned, a source acknowledging the cancel of an abandoned join, a
re-replication pass parked because its roster fetch failed, a pass fetching
its roster, a run of the pass starting, writes and where they were forwarded or mirrored, kills, silences),
and ask TLC whether
some behaviour of the model takes the same steps in the same order. A trace no
behaviour explains fails the test with the first event left unexplained. The
model closes a forwarding or mirroring window in a step the trace does not
name, so a forward or mirror missing from the trace is explained by an early
close; only one the model has already closed fails. A trace ends only once the
model has played out too: no join in progress, every member on the published
list, and no re-replication copy still to be sent, so a pass the code never
runs for a new owner fails at the end of the trace. A change the node parked
is owed in the same way: a trace that ends with a member holding a parked
change no run took over fails when the change promotes an owner the copy
would still land on. The model has no
tombstones, so the trace check allows one more step: a pass's copy refused by
a node that a forwarded or mirrored delete reached earlier. It does not check
that every owner ends with the last value, as a run can lose copies in ways
`docs/architecture.html` accepts. The trace checks turn on three flags the
model checking configurations keep off: `STEPWISE` takes apart steps the code
takes apart (a source starting to forward once the migrate request reaches it,
and going on until the cancel of an abandoned join does, a forward to a joiner
replaced by a newer one or lost when the join is cancelled or the joiner
evicted, an abandoned joiner
clearing its cache before it asks to join again, dead copies swept after the
confirmation, a pass opening its mirror window when its run starts, a pass
whose roster fetch fails leaving its change to the next run on the node,
which sends by the roster it fetched, to an owner that started over between
the change and the fetch too,
a node back from a silence in contact once its next heartbeat reaches
discovery, an evicted node starting over once discovery's `G` reaches it, a
node serving by the newest list it got from discovery even before it adopts
it, the reclaim pass removing a copy), `REREGISTER` lets discovery register a
node heard again after its eviction as it is when no member stayed in contact,
and tell it to start over when one did, evicted since or not (during a join, a
node registered so hands off to the joiner too),
and `FLIP_PASS` runs a re-replication pass when a join's transfer moves a
source to a ring without a member discovery dropped.

`CopyLifecycleTrace.tla` does the same against `CopyLifecycle.tla` for a run
in which one join or one decommission moves the key. Its traces hold only
the key's old owners and the node it moves to, and add the client's clears,
a source answering the joiner's `K`, a source keeping the joiner as a
lingering one, the join and leave fences, and a join's rollback. A trace
ends only once no forward or replayed clear is still queued in the model, so
a forward the code never delivers fails at the end of the trace, and only
once the change has played out (each survivor's pass included), except in
the scenario that stops during a rollback. The trace checks run the model
with `INFLIGHT`: a forward the code has taken off its queue is on its way
while later writes queue behind it, rather than being merged into them, and
a `K` that has reached a source is answered even after the joiner's fence
has given up.

Besides the scenarios, `src/sim/trace/random.rs` generates runs from a seed:
a join or a decommission (the leaver possibly evicted mid-drain), gates held
on its nodes at random moments for random spans, and a sequence of sets and
deletes on the key, each by the old list or, once the change is published,
by either. Every run stays inside what `CopyLifecycle.tla` covers. It also
generates runs for `Membership.tla`: joins, kills and heartbeat silences of
random spans, gates held at random moments, and sets and deletes sent by the
client's published list. About a third of them end with an owner of the key
killed and another member evicted while the surviving owner's re-replication
pass is held.

```sh
TLA2TOOLS=/path/to/tla2tools.jar \
  cargo test --bin nanocached-node sim::trace:: -- --ignored \
  --skip from_the_environment
# replay or sweep generated runs (memberships_from_the_environment for
# the Membership.tla ones)
TLA2TOOLS=/path/to/tla2tools.jar SIM_TRACE_SEED=<seed> SIM_TRACES=<count> \
  cargo test --bin nanocached-node sim::trace::random::changes_from_the_environment \
  -- --ignored --nocapture
```

CI runs them on every push to `main` and on every pull request that changes
the server or `spec/tla`, with 16 fixed seeds of each generator; nightly
jobs run 800 new seeds of each. Each scenario is aimed at a fix whose bug leaves a
trace the model cannot explain: an abandoned joiner joining again with the
copies of that attempt, a re-replication pass sending after its node was
evicted, a write forwarded to a joiner after the join was confirmed, a clear
taken during a transfer not forwarded behind the writes before it, a lingering
joiner's `K` answered before its queue drained, a drain sending after its
leaver was evicted, a copy arriving during a rollback being marked, and a
source unwinding a finished handoff on a cancel discovery sent for the
joiner's superseded generation.

`ProxyOrderTrace.tla` checks a run of the proxy against `ProxyOrder.tla`.
The tests in `tests::order_trace` of `src/bin/nanocached-proxy.rs` drive one
client connection through the proxy to mock nodes, record the requests the
reader admits and whether it defers them, each request's order signal being
released, each reply to the client, the rings the proxy publishes, the drain,
and what each mock node applies or refuses. Each request writes its own
number as the value, so what a node holds names the request it came from. A
signal is released only in a named step, so a release the code makes later
than the model fails as soon as a node applies a frame the model has not yet
enqueued. A trace ends only once every node's queue is applied and no
follow-up is left.

```sh
TLA2TOOLS=/path/to/tla2tools.jar \
  cargo test --bin nanocached-proxy order_trace:: -- --ignored
```

CI runs them on the same pushes and pull requests. Their scenarios include a
plain touch pipelined behind an `i`/`k`/`x`, which fails if the touch keeps
the key until
its owners have answered, and a delete pipelined behind an `i`/`k`/`x` result
that the old replica refuses, which fails if the follow-up to the added owner
lands after the delete.

## Configurations

| Spec | Config | Expected | What it checks |
|---|---|---|---|
| `CopyLifecycle` | `copy_join_r1`, `copy_join_r2` | no violation | a join with all fixes in, R = 1 and R = 2, ops start only before the promotion (their legs may land after it) |
| `CopyLifecycle` | `copy_join_writes_after_r1`, `copy_join_writes_after_r2` | no violation | the same, with writes by the old or the new list after the promotion |
| `CopyLifecycle` | `copy_join_clear_r2` | no violation | the same with clears, before and after the promotion |
| `CopyLifecycle` | `copy_join_lingering_r2` | no violation | the next join reaching the sources while the joiner's fence asks them to close |
| `CopyLifecycle` | `copy_join_arrivals_r2` | no violation | a re-replication copy reaching a displaced source that held nothing, during the join or its rollback |
| `CopyLifecycle` | `copy_leave_r2` | no violation | a decommission with all fixes in, the leaver possibly evicted mid-drain |
| `CopyLifecycle` | `copy_join_inflight_r2`, `copy_leave_inflight_r2` | no violation | `copy_join_writes_after_r2` (with at most two ops) and `copy_leave_r2` with messages on their way (`INFLIGHT`), as the trace checks run the model: a forward taken off its queue while later writes queue behind it, and a `K` that reached a source answered after the joiner's fence gave up |
| `CopyLifecycle` | `copy_bug_no_delete_tombstone` | `TransferCopyNotStale` violated | a transfer copy read before a delete lands after the forwarded delete |
| `CopyLifecycle` | `copy_bug_no_expiry_tombstone` | `TransferCopyNotStale` violated | the same with a touch to TTL 0 |
| `CopyLifecycle` | `copy_bug_sweep_before_confirm` | `AbandonKeepsCopies` violated | a dead copy swept at completion, then the join abandoned |
| `CopyLifecycle` | `copy_bug_clear_not_forwarded` | `TargetHoldsFinal` violated | a clear taken during the transfer goes only on the transfer's stream, and a write forwarded before it lands on the joiner after it |
| `CopyLifecycle` | `copy_bug_k_lingering` | `TargetHoldsFinal` violated | a source that the next join made keep the joiner as a lingering one answers its K at once, and a write still queued replaces a newer one made on the joiner |
| `CopyLifecycle` | `copy_bug_mark_after_rollback` | `AbandonKeepsCopies` violated | a copy arriving during a rollback is marked after the marks were restored, and the sweep removes it |
| `CopyLifecycle` | `copy_bug_drain_after_eviction` | `TargetHoldsFinal` violated | the drain goes on after discovery evicted the leaver and replaces a write made on the new owners |
| `CopyLifecycle` | `copy_accepted_fence_gives_up` | `TargetHoldsFinalStrict` violated | accepted: the join fence gives up after 2 s and a queued forward replaces a newer write on the joiner |
| `CopyLifecycle` | `copy_accepted_swallowed_replica_w` | `TargetHoldsFinal` violated | accepted: a write by the old list after the promotion has its leg refused with W by the displaced source and dropped, so the joiner misses it |
| `CopyLifecycle` | `copy_overtaken_forwards` | `WithOvertakenForwards` violated | not listed as accepted: one source's older forward lands on the joiner after another source's newer one, and the first source, having closed its window, forwards nothing newer |
| `CopyLifecycle` | `copy_stale_drain_copies` | `WithStaleDrainCopies` violated | not listed as accepted: the drain reads a copy, the leaver forwards a newer write, and the drain's plain write lands after it |
| `ProxyOrder` | `proxy_order` | no violation | one connection, up to 3 pipelined requests of any kind on one key, the key moved off the primary or the replica and the connection drained at any point, all fixes in |
| `ProxyOrder` | `proxy_bug_result_order` | `InOrder` violated | an `i` does not hold later requests, and its result reaches the replica after a later set |
| `ProxyOrder` | `proxy_bug_after_waits` | `InOrder` violated | an `i` sent inline behind another writes its result to the replica before the earlier one's |
| `ProxyOrder` | `proxy_bug_expire_order` | `InOrder` violated | an expiring touch does not hold later requests, and its replica leg expires a later set |
| `ProxyOrder` | `proxy_bug_touch_held_to_replies` | `HeldOnlyToEnqueue` violated | a touch that does not expire, deferred behind an `i`, holds the key until every owner has answered it |
| `ProxyOrder` | `proxy_bug_follow_up_gate` | `InOrder` violated | the follow-up of an `i` result's refused replica leg lands on the added owner after a later set |
| `ProxyOrder` | `proxy_accepted_retried_replica_write` | `InOrderStrict` violated | accepted: a set's refused replica leg, followed up outside the order, lands on the added owner after a later set |
| `ProxyOrder` | `proxy_accepted_rerun_after_primary_w` | `InOrderStrict` violated | accepted: a set the primary refused is re-sent to every owner of the refreshed ring, outside the order, and lands on the replica after a later set |
| `Membership` | `membership_fixed` | no violation | all fixes in: 3 members and a joiner, R = 2, up to 2 writes and 3 membership changes |
| `Membership` | `membership_bug_rejoin_keeps_copies` | `OwnersNotStale` violated | a joiner whose join was abandoned joins again with what that attempt handed it, and the put-if-absent transfer leaves the older copy |
| `Membership` | `membership_bug_pass_after_eviction` | `OwnersNotStale` violated | a re-replication pass keeps sending after discovery evicted its node, and brings back a key deleted on the remaining owner |
| `Membership` | `membership_accepted_swallowed_legs` | `WithSwallowedLegs` violated | accepted: a refused replica leg the refresh does not resolve leaves an owner with the older value |
| `Membership` | `membership_accepted_revived_copies` | `WithRevivedCopies` violated | accepted: a displaced copy a rewrite released, made an owner again by an eviction inside the reclaim grace, is served and handed on |
| `Membership` | `membership_orphaned_writes` | `WithOrphanedWrites` violated | not listed as accepted: a write acknowledged by a node discovery already evicted, before it learns so, reaches none of the published owners |
