# E2E scenarios

Docker-based end-to-end scenarios used to reproduce and regression-check
cluster-level behaviour (data loss on join/eviction, slow-node tail latency,
SDK shutdown/leak behaviour, hostile-peer resource exhaustion).

**These are not run in CI** — except the hostile-load memory suite
(`hostile/`, below), which has its own nightly workflow. Several take minutes
to an hour and need Docker, multiple containers, `NET_ADMIN` (netem), and
published images. CI only *lints* the scripts (shell syntax + `shellcheck`,
Python `py_compile`) so they stay runnable; it never executes them. Run them
by hand when investigating or verifying a fix.

Script arguments, environment variables and output formats here may change in
any release; nothing under `tests/` or `tools/` carries a compatibility
promise (see `docs/compatibility.html`).

## Prerequisites

- Docker.
- Images: `nanocached-node:<tag>` and `nanocached-discovery:<tag>` (build from
  this repo, or pull `ghcr.io/nanocached/...`), and an `e2e-client` image with
  the Python SDK installed (`pip install nanocached==<ver>`). A few scenarios
  also build `probe-dotnet` / `alpine` helpers on the fly.
- Scripts resolve their own directory via `$0`, so they run from anywhere.

## Scenarios

Each `i*.sh` is one scenario; the paired `*.py` is its probe/loader.

The scripts that assert (their rows say what fails them) exit non-zero on a
failure. The ones marked **No verdict** are diagnostics: a clean exit means the
scenario ran, not that the behaviour is right, so read what they print.

| script | what it shows |
|---|---|
| `i96.sh` + `churn96.py` | address-churn: reconnect-cooldown map never purges departed addresses, and Python re-raises the stored exception so its traceback grows on every cooldown hit (white-box + tracemalloc). Needs a *new port* per round — Docker reuses a removed container's IP immediately. **No verdict:** it prints what it measured and exits 0 (1 only if its setup did not come up); read the output. |
| `i93.sh` + `probe93.py` | a join abandoned after a node's local handoff completes leaves `known_ring` stale, so the node answers `W` for its own keys until the next heartbeat (window ≤ 5 s). **No verdict:** it prints what it measured and exits 0 (1 only if its setup did not come up); read the output. |
| `i92.sh` + `fakedisc92.py` | a hostile discovery flooding the heartbeat ack with a newline-less roster line OOM-kills a node in seconds (`read_heartbeat_ack`'s unbounded `read_until`), bypassing `--max-memory`. `honest` mode is the control. **No verdict:** it prints what it measured and exits 0 (1 only if its setup did not come up); read the output. |
| `i91.sh` + `probe91.py` | hedge-leg-vs-`close()` race. Did **not** reproduce on the Python SDK (80/80 closes raced active hedged reads, zero leaks); kept as a regression guard and a template for the other SDKs. |
| `lr.sh` | 1-hour soak/churn long-run (kill/restart rounds, dual Python+.NET load, memory-trend analysis). **No verdict:** it prints what it measured and exits 0 (1 only if its setup did not come up); read the output. |
| `joinstale.sh` | stale-by-one after a join, with a versioned writer (`stalewrite.py`): the forwarding grace lets an old owner forward a client write to the joiner as an unconditional `U` after acking the client, so a lagging forward of an older version can land after a newer direct write and overwrite it. A, B -> join C -> (`KILL=1`: kill C) -> join D; the writer reads every key back `TAIL` s after D is promoted. **No verdict:** it prints the writer's stale / miss counts and the load, and exits 0 (1 only if its setup did not come up). `NODE=... DISC=... KILL=1 TAIL=3 RECHECK=45 ./joinstale.sh` |
| `repro582.sh` | deterministic reproduction of a loss: a copy a decommission hands back to a node, re-marked dead by a client write the node serves while the join that displaced it is unconfirmed, and swept under the pre-leave ring. Knobs (`DISPLACED`, `SEED`, `DELAY_MS`, `WRITE_AFTER`, `CLIENT_DELAY_MS`) are listed in the script header. **No verdict:** it prints the misses per key class and exits 0 (1 only if its setup did not come up). `NODE=... DISC=... ./repro582.sh` |
| `scalein.sh` | graceful node scale-in under load: R=2, 3 nodes, SIGTERM one mid-load → decommission (handoff, immediate leave, forwarding window), exit 0, membership 3 → 2 within 30 s of the exit. Asserts zero misses/corruption in the load (and that it completed a minimum number of ops, so a loader that never ran cannot pass) and zero loss on an untouched key range. Needs `:dev` images built from a post-v0.3.0 commit (see the script header). |
| `proxydrain.sh` | graceful proxy scale-in under via-proxy load: 2 proxies, SIGTERM one → immediate `Q` deregistration (the roster must show 1 proxy within 30 s of the SIGTERM, else FAIL), in-flight finish, exit 0, clients reconnect to the survivor. Same corruption/minimum-ops/zero-loss assertions. Mounts the repo's Python SDK for `via_proxy`. |
| `chaos.sh` | join → decommission → kill/restart rounds under hedged Python load (R=2, 3 nodes). Asserts leaver exit 0, load 0 miss / 0 corrupt (with a minimum number of ops, so a loader that never ran cannot pass), and 0 loss on an untouched key range. The load is sized to cover every round including the heal waits, and the run fails if it had already ended when the last round finished (the last rounds would have run without it); an `EXIT` trap removes the containers on Ctrl-C. Must **PASS**: the loss it was written to expose (an eviction never re-replicating) is fixed — it has passed since, with 0 miss / 0 corrupt / 0 err on the untouched range — and the two other bugs it exposed on the way are fixed too. A failure here is a real regression, never a known loss. After each decommission it prints the leaver's drain (handoff time against the budget, entries left behind at R=1) and waits for every survivor's re-replication pass before the next round, so the next fault lands on a healed cluster. Also runs `touchload.py` next to the load and asserts its oracle (below); `DELETE_ORACLE=1` adds the delete oracle. `SCHEDULE=roll` runs a rolling upgrade instead: every round SIGTERMs the oldest node, starts a new one and goes on once the new node's `/readyz` answers 200, plus `ROLL_SETTLE` seconds (0 by default), waiting for neither the membership nor the survivors' re-replication, as an orchestrator gated on readiness does not; `ROUNDS=3` replaces every starting node once. `BOOT_SETTLE=70` waits out the bootstrap joins' forwarding windows (the second node's join displaces nobody, so the first node forwards for its whole window) before the loads start, so the first round's results are not mixed with that window. `ROUNDS=6 NODE=... DISC=... ./chaos.sh` |
| `reclaim970.sh` + `reclaim970.py` | a key deleted or expired by a touch while a former owner holds the dead copy a join took from it came back when a leave made that node an owner again before the mark sweep had removed the copy (and the same dead copy was handed on by that node's re-replication, decommission drain or join transfer). 3 nodes, join `d`, `GAP` s later expire / delete / rewrite 600 keys each through the SDK, decommission `a` (`KILL=1`: kill it) after `DELAY` s, read every key from every node raw 10 s and 140 s after the leave. Must be 0 in every class; before the fix 99–106 of 600 expired and deleted keys were back. `NODE=... DISC=... [GAP=0] [DELAY=0] [KILL=0] ./reclaim970.sh` |
| `abandon.sh` | a join abandoned after the joiner got part of its handoff, then the same joiner joining again: it must not keep that attempt's copies (the next handoff is put-if-absent, so a kept copy beats the owners' newer value and a key deleted in between comes back). R=2, 3 nodes; `c` paused so only `a` and `b` complete their share to joiner `j`; `j`'s discovery connection cut with iptables until discovery's keepalive fails it (~25 s) and the join is abandoned; through the SDK every `r` key expired, `e` key deleted, `k` key rewritten (`reclaim970.py`, 2,000 each); the cut lifted, `j` joins again and is promoted; every key read raw from every node. Asserts 0 keys in every class, `j` serving at least a quarter of the `k` keys at v2 (so a joiner answering nothing cannot pass), and 0 miss / 0 corrupt / 0 err on an untouched range. Exits 3 (INCONCLUSIVE, neither pass nor fail) when discovery's log has no `join abandoned` within 75 s of the cut. Needs `NET_ADMIN` (builds a small `e2e-nettools:abandon` image with iptables). With the fix reverted, `j` serves about 1,000 keys of each class stale. About 3 min, 2 of them discovery's startup grace. `NODE=... DISC=... ./abandon.sh` |
| `touchload.py` + `touchcheck.py` | the touch workload (`t` / `y`: touch, get-and-touch, batched forms, 0 / short / removed TTLs) with an oracle, run by `chaos.sh` so every form crosses join, decommission and kill-restart windows (the scenario sends the loader `SIGUSR1` as each round starts; one round's share of the expiring and TTL-removing turns then lands in that window). Three key classes, every value the key's index in decimal: keep-alive keys touched every pass with the same TTL (a touch answering `False` or a get-and-touch missing is a lost copy); keys shortened to a TTL and then touched to no TTL (a copy that missed the removal expires and is missing at the end); keys expired by a touch (a copy that missed it lingers). The last two kinds of failure are printed, not asserted: a touch that reached one owner only is not repaired by re-replication, accepted behaviour (`n_miss`, `n_missing_on_owner`, `x_present`, `x_lingering_keys`); lost copies of the keep-alive keys, a wrong primary TTL and corrupt values are asserted. `touchload.py` reports through the SDK after a settle (anomalies are also printed as they happen, timestamped, to line up with the round log); `touchcheck.py` then reads every key from every live node raw: owners (`G`, a non-owner answers `W`), the primary's remaining TTL (a delta-0 `i`, which never changes it), lingering copies of expired keys. Both are also usable standalone against any cluster. |
| `delload.py` + `delcheck.py` | the delete workload with an oracle, run by `chaos.sh` when `DELETE_ORACLE=1` (off by default until it has run clean a few times in a row on main). Two key classes: keys deleted by a client `D` (no node may answer them afterwards: a copy that comes back is one a transfer, a pass, a relay or a window forward carried from before the delete) and keys deleted and then set again 1-6 s later (no key may read back another value through the SDK and no owner may hold another value; a deleted key still served, and a re-set key missing through the SDK or on an owner, are printed, not asserted, as accepted behaviour: a delete or a set acknowledged inside a decommission's forwarding window can be undone by the leaver's lagging unconditional forward, and a tombstone the delete left can refuse a fresh copy after a membership change). Turns come in bursts on `SIGUSR1` like the touch loader's. `delload.py` reports through the SDK, `delcheck.py` reads every key from every live node raw. Both are also usable standalone. |
| `ttlload.py` + `ttlcheck.py` | the set-with-TTL workload with an oracle, run by `chaos.sh` when `TTL_ORACLE=1` (off by default until it has run clean a few times in a row on main). Two key classes: new keys set with a TTL of 20 s or 40 s, and keys seeded without a TTL and then set again with one. Every key is read back at half its TTL (a miss is a copy lost or expired early; a read that would only start after the earliest expiry, because the worker was stuck retrying against a killed node, is skipped and counted) and, once the last acknowledgement plus the TTL plus a margin has passed, no node may answer a new key with a value (a copy that is still there kept a longer TTL than the one set); a seeded key still answered is printed, not asserted, as accepted behaviour (a TTL write acknowledged inside a decommission's forwarding window can be overwritten by the leaver's lagging forward of the older no-TTL copy). Turns come in bursts on `SIGUSR1` like the touch loader's. `ttlload.py` reports through the SDK, `ttlcheck.py` reads every key from every live node raw. Both are also usable standalone. |
| `casload.py` + `cascheck.py` | the compare-and-set workload with an oracle, run by `chaos.sh` when `CAS_ORACLE=1` (off by default until it has run clean a few times in a row on main). Two clients, each with its own ring view, race on every key. Chain keys: both append a unique tag with `get_with_token` and `replace` until the replace answers true; asserted are no tag twice, no tag nobody tried and no key vanishing. Race keys: both `put_if_absent` a different value; at most one may win (a second is printed, see below), the value left must be the winner's, and a key that was written or found present must not disappear. Acknowledged tags missing from the final value, or from one owner, are printed, not asserted: a lagging forward in a join's or a kill's rejoin window rewinds the key and the next replace succeeds on the older value, accepted behaviour. So is a double win on a race key: just after a joiner is promoted, a client with the old ring and one with the new ring have different primaries and both win (`--oplog` records each contender's owners to tell). `casload.py` reports through the SDK (and writes every operation with `--oplog`), `cascheck.py` reads every key from every live node raw. Turns come in bursts on `SIGUSR1` like the touch loader's. Both are also usable standalone. |
| `incrload.py` + `incrcheck.py` | the INCR workload with an oracle, run by `chaos.sh` when `INCR_ORACLE=1` (off by default until it has run clean a few times in a row on main). Two clients, each with its own ring view. Parallel counters: four concurrent increments per turn; serial counters: four one after the other. Asserted: no counter vanishes or turns non-numeric, no value, answer or owner copy above acknowledged plus failed increments, no serial answer more than one (plus the failures since) above the highest answer the counter has had. Printed, not asserted: values below the acknowledged count and serial answers at or below the previous one (a lagging forward in a join's or a kill's rejoin window rewinds the counter), serial answers that jump back up to that highest answer after such a rewind (`is_restore`: a later forward carrying the newer value put it back; `incrload_selftest.py` checks the classification), and a replica behind the primary (two clients incrementing one key at once; `incrcheck.py` tells primary from replica, `--clients 1` does not show it). `incrload.py` reports through the SDK, `incrcheck.py` reads every key from every live node raw. Both are also usable standalone. |
| `clearload.py` + `clearcheck.py` | the clear workload with an oracle, run by `chaos.sh` when `CLEAR_ORACLE=1` (off by default until it has run clean a few times in a row on main). Each cycle, in a namespace of its own: 20 sets, a namespace clear, 20 sets of other keys; control keys in the default and in a named namespace are never cleared. Asserted: a key set after a clear never holds another value, no control key goes missing or changes. Printed, not asserted: keys set after a clear that are missing on the owners and keys set before it that are still there (a forwarded clear applied after the client's next writes, a copy read before the clear landing after it; both accepted behaviour in `docs/architecture.html`). `clearload.py` reports through the SDK, `clearcheck.py` reads every key from every live node raw. Both are also usable standalone. |
| `multiload.py` + `multicheck.py` | the multi-set workload with an oracle, run by `chaos.sh` when `MULTI_ORACLE=1` (off by default until it has run clean a few times in a row on main; `MULTI_ARGS=--single` sends each batch as concurrent single sets instead, for an A/B). Two key classes (default namespace, namespace `mns`), 2,000 keys each; a turn is one `set_many` of ten keys, each with its next generation. A normal return acknowledges every key, `PartialSetConnectionLostError` the keys in `partial_keys`, any other error none. Asserted: no key missing, corrupt or newer than the last attempt through the SDK, and on every owner no missing, corrupt or newer copy. Printed, not asserted: keys older than the last acknowledged generation, on an owner (split into primary and replica) and through the SDK, and owners that differ (a replica leg's failure is swallowed by the SDK, accepted behaviour in `docs/architecture.html`). Turns come in bursts on `SIGUSR1` like the touch loader's. `multiload.py` reports through the SDK, `multicheck.py` reads every key from every live node raw. Both are also usable standalone. |
| `freshjoin.sh` | a node that joined seconds earlier is decommissioned or killed under load (`MODE=decom-fresh` / `kill-fresh`, with `GAP` seconds after promotion), with an earlier joiner still lingering (`decom-lingering` / `kill-lingering`), or a join lands while the oldest node drains (`decom-join`); `*-rejoin` adds one more join afterwards. Prints the nodes' entry counts and the WARN/ERROR categories. Found that a joiner that leaves within one heartbeat interval (`decom-fresh GAP=1`) was never seen by the senders, and was the regression set for the fixes that followed. Exits non-zero on any FAIL (it once printed FAIL and exited 0), and exits 2 before starting anything on a `MODE` it does not know (the valid ones are listed in the script header). `NODE=... DISC=... MODE=decom-fresh GAP=1 ./freshjoin.sh` |
| `proxykill.sh` | via-proxy load (2 proxies, 3 nodes, R=2) while a node is killed, evicted and started again on the same IP. Asserts 0 miss / 0 corrupt (with a minimum number of ops, so a loader that never ran cannot pass) and 0 loss on the untouched range; the `RetryableError`s in the load are the proxy's `R` for a dead primary until eviction. Exits non-zero on any FAIL. Needs `PROXY=...` as well. |
| `hbloss.sh` | one heartbeat left unanswered on a live connection (no ack, no FIN, no RST) must not cost the node its membership or its cache. 3 nodes, R=2, `--liveness-timeout 15`, hedged load; each round (`ROUNDS`, default 3, one node each) blackholes that node's established heartbeat connection to discovery by source port in a `NET_ADMIN` sidecar for `HOLD` s (25) while new connections pass. Asserts per round that the node opened a new connection to discovery while the rule held (otherwise the fault did not land) and that discovery evicted nobody, and over the run no "dropping the cache and joining again" on any node, membership back at 3, load 0 miss / 0 corrupt (with a minimum number of ops), untouched range clean. Exits non-zero on any FAIL. With the ack read under a 10 s timeout and a full interval's wait before the redial, every round evicts the node at about 15 s and it clears its cache on the `G`; the load's misses stay 0 then (R=2 and hedging hide the wipe), so the eviction and cache-drop counts are what catch it. About 2.5 min. `NODE=... DISC=... CLIENT=... ./hbloss.sh` |
| `restart.sh` + `load_diag.py` + `analyze_restart.py` | kill a node and start it again on the same IP the moment it is evicted, under a loader that prints the client's ring and routed owners on every miss; `analyze_restart.py <logdir>` classifies the misses against the node and discovery logs. Must be 0 misses: before the fix a client whose bootstrap dial to the dead member was still pending connected to the restarted process under the dead name and read `N` from it before promotion (150-870 per run). Exits non-zero on a miss, a membership step that timed out, a load that did not finish or did fewer than `MIN_OPS_S` (10) ops per second, a seed that failed or timed out, or an untouched key range (`k20000`..`k29999`) that does not read back clean. `NEWIP=1` blocks the old IP, `DELAY=n` delays the restart. `PROBE_MAX=0 NODE=... DISC=... ./restart.sh` |

## Hostile-load memory suite (`hostile/`)

The real node, proxy and discovery binaries in containers with a hard memory
limit, driven by inputs that once OOM-killed them. Each scenario passes when
the process is **never OOM-killed and its peak RSS (`VmHWM`) stays under a
stated fraction of its limit**; every wait has a deadline and `run.sh` puts
each scenario under a watchdog. The clients are plain-socket Python scripts
in a stock `python:3.12-alpine` container, so nothing but Docker and the
three images is needed:

```
docker build --target node      -t nanocached-node:hostile .
docker build --target discovery -t nanocached-discovery:hostile .
docker build --target proxy     -t nanocached-proxy:hostile .
tests/e2e/hostile/run.sh [scenario ...]       # all three by default
```

`NODE`, `DISC` and `PROXY` override the image names (to point a scenario at
a build with a fix reverted), `SCENARIO_TIMEOUT` the per-scenario watchdog
(seconds, default 600). It runs nightly and on demand in the *Hostile load*
workflow, not per push: three image builds and several minutes, on a runner
whose memory limits are noisier than a unit test's.

| scenario | container limit | what it does | passes when | history |
|---|---|---|---|---|
| `proxy_inflight_bytes.sh` | proxy 512 MiB | one connection pipelines 300 x 1 MB `S` while the node is `docker pause`d (its connection stays open, replies never come) | peak RSS < 50%; the proxy stops reading instead (the client's send blocks) | the proxy bounded in-flight requests by count, not bytes; its other per-connection buffers (the response backlog of a client that stops reading, an idle read buffer, `m`/`o` frames of one-byte keys) share the byte budget |
| `node_stalled_joiner.sh` | node 256 MiB, `--max-memory` 64 MiB | a third node joins and is paused as soon as the handoff starts; 8 connections write `s` frames with a unique ~1 MB namespace and a 2-byte write | peak RSS < 85%; the node holds the clients' acks instead of queueing without bound | the forward queue had no byte bound and pinned whole frames; reply buffers and per-frame working memory also stack across connections |
| `discovery_blocked_q.sh` | discovery 256 MiB | 1,024 proxies registered with `Y`, then 4 containers x 256 connections with a 1 KiB receive buffer ask `Q` and never read | peak RSS < 50% | the `Q` reply was built per request and held while the write blocks |

Reverting the fix a scenario guards makes it fail (the node
and discovery are OOM-killed; the proxy reaches ~500 of its 512 MiB). The
known patterns not yet covered, each a new scenario here: 1,002
half-open ~1 MiB frames from four source IPs, `PendingClears` holding 1,024 `c`
frames, a `/metrics` body that grows with the namespaces, `--max-memory`
against tiny entries, an `m`/`o` frame of one-byte keys.

## Chaos nightly and the release criteria

`.github/workflows/chaos-nightly.yaml` runs `chaos.sh` with every oracle on
(`DELETE_ORACLE`, `TTL_ORACLE`, `CAS_ORACLE`, `INCR_ORACLE`, `CLEAR_ORACLE`,
`MULTI_ORACLE`, and the touch oracle that is always on), `ROUNDS=6`, one run
per runner. It reports and does not gate tagging. The accepted behaviour each
oracle prints is in the job summary, so its size can be followed from run to
run; the logs are kept for 14 days.

- Every night it runs 3 cells: an early warning, so a regression is looked at
  while the commits that could have caused it are few.
- By hand (`gh workflow run chaos-nightly.yaml -f cells=21`, or Run workflow
  in the Actions tab) it runs as many cells as asked, in parallel.
- Besides those, `roll_cells` cells (1 by default, every night too) run
  `chaos.sh` as a rolling upgrade: `SCHEDULE=roll ROLL_SETTLE=75
  BOOT_SETTLE=70`. Some paths showed only under that schedule: a joiner
  keeping the first of several copies the old owners send it, and a client's
  replica write failed by the node-list refresh that drops a node that has
  just left.

The node image of these runs is built with the `trace` cargo feature
(`src/trace.rs`, selected by `NANOCACHED_TRACE_PREFIX`): it writes a `TRACE`
line to stderr for each request, apply and forward of the keys whose names
start with one of the prefixes, with the values involved, so a key can be
followed through the cache and the forward paths. The nightly traces the
serial INCR keys (`is`) and the put-if-absent keys of the CAS oracle (`cp`),
whose lines are there to read when a copy goes missing on an owner; no check
runs over them. Once every node's log is saved, `chaos.sh` runs
`incrtrace.py` over them: per key, the increments the nodes applied against
the ones the loader saw acknowledged or left in doubt, and whether any
increment started from a value no increment had produced. Both are asserted,
so a serial INCR answer the oracle cannot explain (one more than the
increments asked for) comes with the node-side timeline of that key in the
run's logs instead of a count alone; fewer applications than acknowledged is
printed only. A node hands its `TRACE` lines to a writer thread through a
bounded queue and drops what does not fit when stderr falls behind, so a
stuck log pipe cannot stall the node; it writes `TRACE dropped lines=<n>`
into the stream. A name longer than 256 bytes is shown cut, followed by
`...(+<n> bytes)`, and a line longer than 4 KiB is cut and ends in
`...(cut)`, so the queue stays bounded in bytes too. With such a line in the logs the check cannot tell a
missing line from a phantom, so it reports `trace_lines_dropped` and leaves
`value_from_nowhere` at 0. The lines still queued when a node is SIGKILLed
are lost with no such line, and the replica that takes over then serves an
increment from a value no traced increment produced. `chaos.sh` writes each
kill to `killed.txt` and `incrtrace.py --killed` does not count such a step
when the node that applied the last traced increment before it was killed
between the two and the loader sent at least as many increments without a
traced application as the step jumps over (printed as
`NOWHERE_AFTER_KILL`, `value_from_nowhere_after_kill`); a step the loader's
counts cannot account for still fails the run. `incrtrace_selftest.py` checks
this on hand-made logs. With the node built without the feature the check
prints that it found no `TRACE` lines and asserts nothing. `incrtrace.py` itself failing (a non-zero exit, or a last line that is not its
summary) fails the run instead of reading as "no `TRACE` lines".

Why `is` alone: a day of the nightly tracing `tn,cp,cc` (about 300,000 lines
a cell) had eight of ten cells fail on oracles whose keys were not traced,
with the join and rejoin migrations about fifteen times slower than usual,
and three cells of the same commit without tracing passed; `tn` alone (about
110,000 lines) and `is` alone (about 350,000 lines, 30 cells) ran with the
usual round times and no failure. The volume of stderr is the suspect, not
confirmed. To trace other keys in a local run, build the node with
`docker build --target node --build-arg FEATURES=trace .` and pass
`NENV="-e NANOCACHED_TRACE_PREFIX=<prefix>[,<prefix>...]"` to `chaos.sh`.

Why 21 and not one pass: the failures the oracles found before a release
showed in one run of six to nine. Against a failure that shows in one run of
seven, one clean run (what a pre-release check had) leaves it unseen in 86 %
of cases, three clean runs in 63 %, and twenty-one clean runs in 4 %.

A release of the node or discovery is judged by:

1. `chaos-nightly.yaml` run by hand with `cells=21` on the release commit:
   all 21 cells, and the rolling-upgrade cell, PASS.
2. `scalein.sh` and `proxydrain.sh` pass once on images built from the
   release commit.
3. A failure in either is followed to its mechanism, from a trace or a
   deterministic reproduction, before the release goes on. A rerun that
   passes is not a resolution; the families behind the touch and expiry
   fixes failed one run in six to nine.

SDK and adapter releases that do not change the node or discovery are
judged by their own test suites.

## Shared helpers

- `cl.sh` — sourced by the scenarios: `disc_up`, `node_up`, `members`,
  `wait_members`, `load`, `load_ops`, `summ`, `warns`. `NODE`, `DISC` and
  `PROXY` default to the `:dev` tags (`nanocached-node:dev`,
  `nanocached-discovery:dev`, `nanocached-proxy:dev`), the images the scenario
  headers ask you to build from the checked-out tree; `i92.sh` (which does not
  source `cl.sh`) defaults its `NODE` the same way.
- `disc.py` (query `L`), `verify.py` (seed/check; `scalein.sh`, `proxydrain.sh`,
  `proxykill.sh`, `freshjoin.sh` and `chaos.sh` run each under `tmo 300` in a named
  container, and a seed that fails or times out ends the run, a check with no
  result fails it), `load.py` (mixed load,
  `--hedge`; every key it writes holds `verify.py`'s value for that key, and a
  read that returns any other bytes is counted as `corrupt`; the scripts
  that assert on the load also require `ops` >= `MIN_OPS_S` (10) per second),
  `stats.sh` + `memtrend.py` (RSS sampling + slope).
- `CLIENT=<image>` overrides the `e2e-client` image name in `cl.sh` and
  `chaos.sh` (the other scenarios still use the literal name).

## Scenario catalogue

[`SCENARIOS.md`](SCENARIOS.md) is the full catalogue — every scenario across
all rounds (single-node, cluster, long-run, the v0.2.0→v0.3.0 verification
rounds, and the post-v0.3.0 review reproductions) with its measured result.

## History

These grew out of the v0.2.0 → v0.3.0 verification effort (the cluster-side
data-loss findings), then the post-v0.3.0 review.
