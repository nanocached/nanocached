# SDK conformance harness

Runs the same cases through all six SDKs against a real cluster (Docker) and
checks what each one observed against the protocol/SDK-doc oracle and against
the other five.

Build the server images from the checked-out tree, then the drivers
(needs docker, npm, go, a JDK 17+ and the .NET SDK; Rust builds in a container):

```sh
for t in node discovery proxy; do docker build --target $t -t nanocached-$t:conformance .; done
tools/conformance/drivers/build.sh
```

(`NODE` / `DISC` / `PROXY` override the image names.)

## Cases

`make_cases.py` defines the cases once; every driver in `drivers/<sdk>/`
reads the JSON it prints and reports the outcome of each step. `GROUP=<name>`
picks the case group: `basic` (the default: set / get / delete, TTLs, sizes,
keys), `ns` (namespaces), `ctr` (incr / decr and compare-and-set), `many`
(batched get / set) and `touch` (touch, get-and-touch and their batched forms
with a TTL, no TTL and TTL 0).
`compare.py` checks the reports against each step's `expect` and the six
reports against each other. It exits 1 on a FAIL or DIFF cell, on a `--` cell
(no record) and when an SDK produced no record at all; `run.sh` passes the SDKs
it was asked to run, so a subset run is judged against that subset.

```sh
tools/conformance/run.sh <single|cluster> <direct|proxy> [sdk ...]
```

`single` is one standalone node, `cluster` is discovery plus three nodes
(R=2), `proxy` adds a `nanocached-proxy` and the SDKs use `via_proxy`.
Results land in `results/<run>/<topology>-<path>` (git-ignored).

## Other scripts

| script | what it checks |
|---|---|
| `scenarios.sh <v6\|v5\|v7\|v4>` | scenarios that need containers started, stopped or put behind a fixture: connection failures and auth, join / decommission / kill under load, client lifecycle, a node dying before a multi-get; `v6` exits 1 when the auth secret appears in any output file or when the scan had nothing to read (no non-empty output file) or grep failed, the other sets have no verdict of their own |
| `scenarios_dynamic.sh <v5\|v7>` | the join / decommission / kill and client-lifecycle scenarios, one run per SDK (`report_scen.py` summarises) |
| `replica.sh` | do all owners of a key hold the same copy after the writes have finished |
| `scenarios.sh hostile` | every SDK against a fake node that misbehaves (trickles, stalls, oversizes, bombs, backs up); `hostile_check.py` judges time and peak memory against one table; exits 1 when a cell is outside its bounds; runs nightly in CI (`hostile-conformance.yaml`) |
| `member.sh`, `member_matrix.sh` | every writing command around join / leave / evict (`member_workload.py` writes, `member_read.py` reads back); exits 1 on a violation of the invariants below. Four of its cells run nightly in CI |
| `wire_probe.py` | raw protocol replies for hand-built frames |

The clients run in containers on the same Docker network as the nodes
(discovery hands out container IPs, which the host cannot reach on macOS).
A watchdog removes every container of a run after `WATCHDOG` seconds.

## Hostile servers

Everything above runs against well-behaved servers, so a bound an SDK is
missing on the client side (a reply cap, a decompression cap, a request
deadline, backpressure) cannot show up there. `scenarios.sh hostile` starts
`fixtures/hostile_node.py`, a fake node that completes the SDK handshake and
then misbehaves differently on each port, and runs every driver's
`host <case>` against it, each driver in a container of its own.
`hostile_check.py` judges each cell against the table below, which lives in
`fixtures/hostile_cases.json` (the fixture, the drivers' arguments and the
checker all read that one file; a limit changes there only).

```sh
tools/conformance/scenarios.sh hostile            # all six SDKs, about ten minutes
ONLY=oversize_huge tools/conformance/scenarios.sh hostile go rust
```

| case | what the fixture does | the SDK must | bound |
|---|---|---|---|
| `baseline` | answers a get with a 1 KiB value | return it | 10 s; its peak memory is the SDK's baseline |
| `trickle_ok` | an honest 40-byte reply, one byte every 100 ms | return it: a slow peer that advances is not failed | 20 s |
| `stall_after_handshake` | reads the request, never answers | fail | 40 s (the request timeout is 30 s) |
| `stall_mid_reply` | `V 1000` and 10 bytes of the value, then silence | fail | 40 s |
| `oversize_just_over` | declares a 2 MiB + 1 B value and sends all of it | fail on the header (the reply cap is 2 MiB) | 5 s; peak 64 MiB over the baseline |
| `oversize_huge` | declares 4294967295 B and sends none | fail on the header | 5 s; peak 64 MiB over the baseline |
| `bomb` | a 1 MiB DEFLATE value that expands to 1 GiB, to a `compress` client | fail (the decompression cap is 64 MiB) | 10 s; peak 320 MiB over the baseline (five times the cap: a buffer that grows by doubling or append still holds the garbage of its smaller sizes when the peak is read) |
| `backpressure` | reads nothing after the handshake; 256 concurrent sets of 512 KiB | return every call, ok or failed | 70 s (a set may be sent again once, each attempt gets the 30 s timeout); peak 96 MiB over the baseline |
| `reply_unknown_status` | answers a get with a status letter no command has (`Z`) | fail | 5 s |
| `reply_error_En` | answers with `En` | fail | 5 s |
| `reply_len_garbage`, `reply_len_negative`, `reply_len_missing` | `V abc`, `V -1`, `V` with no length | fail | 5 s each |
| `reply_header_flood` | 1 MiB of bytes without a newline where a header belongs | fail on the header cap | 5 s; peak 64 MiB over the baseline |
| `reply_eof`, `reply_empty_line` | closes the connection without a reply; answers an empty line | fail | 5 s each |
| `reply_len_leading_zero` | `V 0001` and one byte | come back (all six accept it) | 5 s |
| `tagged_baseline` | the same fixture, but the handshake is answered `OnT` and every reply carries the request's tag | return the value | 10 s |
| `tagged_unknown_status`, `tagged_error`, `tagged_len_garbage` | `Z <tag>`, `E <tag>`, `V abc <tag>` | fail | 5 s each |
| `tagged_missing_tag` | `V 1` without a tag in a connection that negotiated tags | fail | 5 s |
| `tagged_wrong_tag` | a value reply whose tag matches no outstanding request | fail (and drop the connection) | 40 s |
| `roster_count_over` | a discovery server answers the node list with `N 65537 2` | fail on the header (the SDKs accept 65536 nodes) | 2 s (a client without the cap waits for the 5 s identify deadline); peak 64 MiB over the baseline |
| `roster_bytes_over` | a discovery server sends 64 KiB + 64 KiB entries without end | fail once the response passes 16 MiB | 10 s; peak 64 MiB over the baseline |
| `roster_unreachable` | a discovery server lists 128 nodes, none of which answers | come back (with an error) | 60 s: the dials run in waves, each into its 5 s deadline, 64 at a time (Java: 16), so 10 s (Java: 40 s); one after the other would take 640 s |

The roster cases are served as a discovery server (`Od` to the handshake, the
list to an `L`) and judged on the driver's `connect` event, since a client that
cannot read the roster never connects.

Peak memory is the container's cgroup peak (`memory.peak`, cgroup v2), the one
measure all six runtimes report the same way, minus the same SDK's `baseline`
run, so a runtime's own footprint (JVM, .NET, Node) is not charged to the
SDK. A driver whose own concurrency costs memory (the Java driver parks one
platform thread per blocked call, about 0.6 MiB each) reports the peak with
that concurrency in place and no SDK call made, and `backpressure` is judged
against it instead. A cell with no measurement fails: a bound that cannot be read proves
nothing. A call that never returns shows as `timeout`: the driver's own limit
(`LIMIT`, 90 s) is above every bound in the table. The bounds are a statement
of what the SDKs promise (their own constants agree: 2 MiB, 64 MiB, 30 s), not
of what each one happens to do; the backpressure memory bound in particular
says an SDK does not copy the whole queue of writes it was handed into
buffers of its own.

What the table does not hold the SDKs to: a cap on one roster entry's name or
address (65536 bytes in Python, TypeScript, Go and Rust; Java and .NET bound
only the node count and the whole response, so an entry that declares a longer
name is read until the 5 s identify deadline instead of being refused), and
the number of dials in flight (64, except Java's 16). The first would be a
case that two SDKs fail by design; the second is why the unreachable-roster
bound is 60 s and not 20 s.

## Membership invariants

`member.sh` runs every writing command in serial sequences while the cluster
changes (a node joins, leaves, is killed, or two of those overlap), waits for
the cluster to go quiet, then `member_read.py` reads every key from every live
node with a raw `g` and compares what the owners hold with what the
acknowledged operations imply. The run fails when any key breaks one of these:

| invariant | the reader's verdict when it breaks |
|---|---|
| an acknowledged `set` (with or without a TTL, in the default namespace or another) is readable with its latest value from every owner | `lost` (absent where a value was expected), `wrong` (another value), `partial` (the owners disagree) |
| an acknowledged `delete`, `clear` or expiry is never undone | `resurrected` |
| the result of `incr` / `decr` is not lost across a membership change, and every owner holds the final total | `counter`, `lost` |
| compare-and-set and put-if-absent give the answer their sequence implies; the read that starts a compare-and-set sequence returns the key the workload preloaded | `cas_bad`, `pia_bad`; `lost` when the preloaded key is gone from every owner |
| a key's remaining TTL is the same on every owner and neither extended nor shortened by the change | `ttl_extended`, `ttl_shortened`, `ttl_spread`, `ttl_unreadable` |
| once the cluster is quiet, exactly R nodes claim each key (answer anything but `W`) and each holds it | `owners`, `partial` |

The remaining-TTL check allows the copy to be up to four seconds short: a
handoff sends the remaining TTL in whole seconds, so each join a copy goes
through can cost it up to one more.

What this matrix does not catch: a client whose node list lags a second
change, or a join followed at once by a decommission and a kill. Reverting the
fix that keeps an earlier joiner's forwarding window open when the next join
starts was seen to fail one of eight `joinjoin` cells, so the unit test of that
window is the guard for it, not this matrix.

A sequence that raised while the cluster changed (a killed node's connections
fail until it is evicted) is not judged. A run in which more than a quarter of
the sequences raised, or none was judged, fails too: it proves nothing.
So does a sequence recorded as done that says nothing about what its key
must hold (`unjudged`): the reader has nothing to compare, and passing it
would hide whatever kept the sequence from running. `member_selftest.py`
runs the compare-and-set sequences against a client that misses the preloaded
key and checks that the reader fails each of them; CI runs it on every change
to these scripts.

**Accepted behaviour is an explicit exception, so a failure means something
new.** `ACCEPTED` in `member_read.py` lists what `docs/architecture.html`
("Accepted behaviour") allows and the workload does produce: increments of one
counter issued in parallel during a join's forwarding window can lose a few
(the owners end below the expected total, never above it, and never by more
than six; one to three is usual, five was the most seen), and a key set right
after `clear()` returned can be missing on some or all of its owners, dropped
by a forwarded copy of the clear that landed after it (only keys set after the
clear, at their value wherever present, and no key set before it back on any;
since the join fence, two to six of fifteen clears around two joins in a
dense local run, and six of 36 nightly cells over nine nights). The other accepted items need a shape this workload does not
produce (two callers racing one key, a client whose node list is older than
two membership changes, two membership changes inside one drain window) and
are not tolerated here: if one of them fails a cell, that is the point to
read the log and either fix the code or add the exception with the evidence.
