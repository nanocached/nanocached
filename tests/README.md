# Test layers of the server

The node, discovery and proxy binaries are checked by the layers below. Each
row says which kind of bug the layer is there to catch and when it runs. A
layer that only runs nightly or by hand finds a bug after it is merged; a new
test goes into the cheapest layer that can show the bug. "Every pull
request" is every one that changes a file the layer reads
(`tools/changed-areas.sh` lists them); CI runs those layers once a night and
for a release too. A merge into `main` by itself runs nothing again.

| Layer | Where | Catches | Runs |
|---|---|---|---|
| Unit tests | `#[cfg(test)]` modules in `src/` and `src/bin/` | a wrong result of one function or one connection handler, given its inputs | every pull request (`make test`) |
| Property tests | `properties` modules in `src/` (proptest) | an input, among many generated ones, for which a stated property fails: a frame chunked differently parsing differently, an encoded command not parsing back, the cache answering or keeping something a plain map with LRU order and TTLs would not, or its byte accounting drifting, a key's owners differing from the top scores of the distinct members, or a join or leave moving more than one owner | every pull request (`make test`, 256 cases, fixed seed); nightly with 200,000 cases and a new seed |
| Simulation scenarios | `src/sim.rs` | a wrong outcome for one chosen ordering of membership and client events: discovery and several real nodes over loopback under a paused clock | every pull request (`make test`) |
| Simulation schedules | `src/sim/schedules.rs` | a deleted or cleared key coming back, an acknowledged value missing on an owner, or a counter short of its acknowledged increments, after a generated sequence of joins, leaves, kills and evictions with nodes held at their send points and clients writing through them; the checks leave out what `docs/architecture.html` lists as accepted for the overlaps a run contains | every pull request (`make test`, 32 fixed seeds); nightly with 800 new seeds |
| Binary tests | `tests/*.rs` | behaviour visible only on a built binary: its log lines, startup warnings, command-line handling, the protocol page's examples | every pull request (`make test`) |
| Staged join check | `src/bin/verify-staged-join.rs` | a join that does not hand over its keys or is promoted too early, on real processes | every pull request (CI) |
| Kani harnesses | `spec/kani/`, `#[cfg(kani)]` modules | an input of a pure parsing or hashing helper, within stated bounds, that breaks its contract | every pull request (CI) |
| Lean proofs | `spec/lean/` | a property of rendezvous hashing that fails for some roster of any size (owners depending on roster order, a join moving keys it does not take, displacing more than one owner); a change to the node's or the proxy's hashing that the Lean model does not make; a way of splitting a frame into reads after which the model of how `parse_resumable` resumes answers differently from parsing it whole; a sequence of any length of reads, displacements and follow-ups after which, in the proxy's order model, a node applies a write below one it already applied and neither was a retry; a change to the Lean transcription of that model that changes the number of states it reaches from the counts recorded from TLC | every pull request (CI) |
| TLA+ models | `spec/tla/` | an interleaving of the join handoff, or of joins, abandons, kills, evictions and re-replication passes, or of a proxy connection's pipelined requests, backend replies, refusals and drain, within the model's bounds, that breaks an invariant | every pull request (CI) |
| TLA+ trace validation | `src/sim/trace.rs`, `src/sim/trace/random.rs`, `tests::order_trace` in `src/bin/nanocached-proxy.rs`, `spec/tla/MembershipTrace.tla`, `spec/tla/CopyLifecycleTrace.tla`, `spec/tla/ProxyOrderTrace.tla` | a simulation run whose events for one key (copies changing, members published and adopted, joins, writes, clears and where they were forwarded or mirrored, kills, silences, join windows closing, fences, rollbacks) no behaviour of `Membership.tla` or `CopyLifecycle.tla` explains, or a proxy connection whose events (requests admitted or deferred, order signals released, replies, rings, the drain, what each owner applied or refused) no behaviour of `ProxyOrder.tla` explains | every pull request (CI; 16 fixed seeds each of the generated joins and decommissions and of the generated membership changes); nightly with 800 new seeds of each |
| Mutation testing | `make mutants`, `make mutants-diff` | code whose change no test notices | by hand |
| SDK conformance | `tools/conformance/` | the six SDKs observing different outcomes for the same case, or one off the protocol | by hand; the hostile cases nightly |
| Membership matrix | `tools/conformance/member.sh` | a writing command losing or resurrecting a value across a join, leave or eviction on a real cluster | nightly |
| Chaos run with oracles | `tests/e2e/chaos.sh` | data loss, stale values and resurrections under rounds of join, decommission and kill-restart with mixed load | nightly; the release criteria are in `e2e/README.md` |
| Hostile load | `tests/e2e/hostile/` | unbounded memory under hostile input on the real binaries | nightly |
| Docker scenarios | `tests/e2e/` | one cluster-level behaviour each: a node or proxy leaving, killed or restarted under load, a lost heartbeat, an abandoned join | nightly; the long soak (`lr.sh`) by hand |

## Where a new test goes

- A bug that depends on the order of membership and client events: a scenario
  in `src/sim.rs` that fails with the fix reverted. The Docker scenarios and
  the nightly runs are for what the simulation cannot reproduce (an SDK,
  TLS, a real network fault, real memory limits). A failing seed of the
  simulation schedules ends in the same state and verdict when run again with
  `SIM_SCHEDULE_SEED=<seed> SIM_SCHEDULES=1` on
  `sim::schedules::schedules_from_the_environment`; replies along the way can
  differ under load.
- A bug in a pure function: a unit test next to it; a property test when
  the property should hold for generated inputs of any size; a Kani harness
  when it should hold for every input within a small bound.
- A new protocol state or transition around a join or a decommission: the
  TLA+ model, with a configuration that shows the invariant broken without
  the fix (`CopyLifecycle.tla` for the order of one change's copies and
  forwards, `Membership.tla` for what happens across membership changes).
