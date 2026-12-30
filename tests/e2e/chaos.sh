#!/bin/bash
# Join/decommission/kill chaos under load. R=2, 3 nodes to start, mixed
# Python-SDK load (hedged reads on) over k0..k19999 while each round does
# one of: JOIN a new node, DECOMMISSION the oldest node (docker stop -t 40
# -> SIGTERM drain, exit code must be 0), or KILL a node (SIGKILL, wait for
# liveness eviction, start it again -> it rejoins as a fresh identity).
# Membership never drops below 3 by construction (join before the next
# decommission/kill), so with R=2 every key keeps at least one live copy
# through a kill and gets re-homed by the following join/decommission —
# provided the cluster has healed from the previous fault. The drain
# budget (--drain-timeout, DRAIN_TIMEOUT, 20 s) is a soft limit: a leaver that runs out
# of it leaves the undelivered keys at R=1 and says so (its drain is
# printed per round: handoff time against the budget, entries left
# behind), and the survivors' re-replication pass for the leave is what
# brings them back to R=2. A kill before that pass finished took the only
# copy of 28 such keys in one cell of 21, so after each decommission the
# script waits (HEAL_BUDGET, 90 s) until every survivor has reported that
# pass before the next round, as an operator retiring one node at a time
# would.
# PASS: every leaver exits 0, the load sees 0 corrupt and 0 miss (pre-seeded
# keyspace, no deletes), and the untouched range k20000..k29999 verifies
# with 0 miss / 0 corrupt / 0 err at the end. err_total is printed, not
# asserted (in-flight ops on a killed node's connections fail once).
# Discovery evicted exactly the nodes this run killed, and no node nor
# discovery logged a panic.
# Printed, not asserted (#563 / #565 / #582): a versioned writer
# (stalewrite.py, s0..s19999) is stopped the moment the last round ends and
# reports how many keys read back older than their last acknowledged
# write ("stale"; a missing or corrupt key is asserted), and every node's nanocached_node_entries is sampled
# after each round into $L/entries.txt (a displaced node holding far more
# than its share is #563's leftover copies).
# Asserted as well: touchload.py runs t/y next to the load (keep-alive touches
# with a 60 s TTL every 4 s, TTL shortened then removed, expiries by touch,
# single and batched; the loader gets SIGUSR1 as each round starts and lands
# one round's share of the shorten/remove/expire turns in that round's window)
# and reports through the SDK after a 50 s settle; touchcheck.py then reads
# every touch key from every live node raw (owners, primary TTL, lingering
# copies of expired keys). PASS needs 0 lost copies of a key whose TTL was
# never changed and every primary TTL as touched (see the two checks at the
# end). A key whose TTL was removed or shortened that a later copy loss
# or ring change leaves missing (n_miss, n_missing_on_owner), and an
# expired key still on a copy (x_present, x_lingering_keys), are printed,
# not asserted: a touch that reached only one owner is not repaired by
# re-replication, accepted behaviour in docs/architecture.html. Replica-side
# nanocached_node_touch_misses_total (entries.txt) is expected: for a minute
# after a join an old owner forwards a touch to the joiner as the value with
# its new TTL, so the client's own leg to the joiner finds an expiring touch
# already applied. Output in $L/touch.log.
# DELETE_ORACLE=1 adds delload.py: client deletes (dx: absent everywhere
# afterwards) and deletes followed 1-6 s later by a set (dr: every owner holds
# the new value), one burst of turns per round like the touch loader, read back
# through the SDK and then raw on every live node by delcheck.py. Asserted: 0
# dr keys read back with another value through the SDK, 0 dr copies of another
# value on an owner, every dr key answered by its owners. Printed, not
# asserted, as accepted behaviour in docs/architecture.html: a dx copy still
# served after the delete and a dr key missing through the SDK or on an owner.
# A delete or a set acknowledged inside a decommission's forwarding window can
# be undone by the leaver's lagging unconditional forward of the copy it read
# before (2 of 21 cells on 2026-11-01, every such key acknowledged within
# seconds of the leaver's handoff completing), and a tombstone can refuse a
# fresh copy after a membership change. Output in $L/del.log.
# TTL_ORACLE=1 adds ttlload.py: sets with a TTL of 20/40 s (ts: new keys, tp:
# keys that held a no-TTL value), one burst of turns per round. Asserted: a
# key read at half its TTL answers (no early miss), and once TTL + 10 s has
# passed no node holds a ts key (SDK read-back, then ttlcheck.py raw on every
# live node). Printed, not asserted: a tp key still held after that — a TTL
# write acknowledged inside a decommission's forwarding window can be
# overwritten by the leaver's lagging forward of the earlier no-TTL copy,
# accepted behaviour in docs/architecture.html (1 of 21 cells on 2026-11-01).
# Output in $L/ttl.log.
# CAS_ORACLE=1 adds casload.py: compare-and-set from two clients with their
# own ring views, one burst of turns per round. cc: two contenders append a
# tag each to a chain value (get_with_token + replace), cp: two put_if_absent
# race for a fresh key. Asserted: no tag twice or one nobody tried, at most
# one put_if_absent wins and its value is the one left, no key vanishes (SDK
# read-back, then cascheck.py raw on every owner). Printed, not asserted:
# acknowledged tags missing from the final value or from an owner, and owners
# holding different chains; a join's or a kill's rejoin window lets a lagging
# forward rewind a key, so the next replace succeeds on the older value
# (accepted behaviour in docs/architecture.html). Output in $L/cas.log. Off by default until it has run clean a few
# times in a row on main.
# INCR_ORACLE=1 adds incrload.py: INCR from two clients with their own ring
# views, one burst of turns per round. ia: four concurrent increments by one
# per turn, is: four serial ones. Asserted: no counter vanishes or turns
# non-numeric, no value, answer or owner copy above acknowledged + failed
# increments, no serial answer more than one (plus failures) above the one
# before (SDK read-back, then incrcheck.py raw on every owner). Printed, not
# asserted: values below the acknowledged count, serial answers at or below
# the previous one, repeated answers and owners holding different values; a
# join's or a kill's rejoin window lets a lagging forward rewind a counter,
# and two clients incrementing one key at once can leave a replica behind
# the primary (ia_short_on_replica); both are accepted behaviour in
# docs/architecture.html. Output in $L/incr.log. Off
# by default until it has run clean a few times in a row on main.
# With a node built with the `trace` cargo feature and
# NENV="-e NANOCACHED_TRACE_PREFIX=is", the serial counters are also checked
# against the node traces once every log is saved (incrtrace.py): the
# increments the nodes applied per key against the ones the loader saw
# acknowledged or left in doubt, and no increment starting from a value no
# increment produced. Asserted. Printed: two consecutive applications 2 or
# more apart (a non-increment write moved the key between them) and loader
# answers no node applied. Output in $L/incrtrace.txt.
# CLEAR_ORACLE=1 adds clearload.py: cycles of 20 sets, a namespace clear and 20
# sets of other keys, each cycle in a namespace of its own, one burst of
# cycles per round. Asserted: no key written after a clear holds a value
# other than its own, the control keys (never cleared, default and own
# namespace) are all there, no node answers a clear with anything but
# success once retried (SDK read-back, then clearcheck.py raw on every
# owner). Printed, not asserted: keys set before a clear that are still there
# (a read-before-clear copy landing after it) and keys set after it that are
# missing on an owner (a clear forwarded late); both are accepted behaviour in
# docs/architecture.html. Output in $L/clear.log. Off by default until it has
# run clean a few times in a row on main.
# MULTI_ORACLE=1 adds multiload.py: set_many() batches of 10 keys (md: default
# namespace, mn: namespace "mns") with a generation per key, one burst of
# batches per round. Asserted: no key vanishes, none holds a generation above
# the last attempted or a value that is not its own (SDK read-back, then
# multicheck.py raw on every owner: no key without an owner, no owner missing
# the key or answering anything else). Printed, not asserted: a key older than
# its last acknowledged generation, on a node or through the SDK, and owners
# holding different generations (a lagging forward, accepted behaviour in
# docs/architecture.html). MULTI_ARGS=--single writes the same batches as
# concurrent set() calls, for an A/B. Output in $L/multi.log. Off by default until it
# has run clean a few times in a row on main.
#   docker build --target node -t nanocached-node:dev .
#   docker build --target discovery -t nanocached-discovery:dev .
#   NODE=nanocached-node:dev DISC=nanocached-discovery:dev ROUNDS=6 ./chaos.sh
export NET=e2e-chaos
E="$(cd "$(dirname "$0")" && pwd)"
source "$E/cl.sh"
P=nch; D=$P-disc:8357
ROUNDS=${ROUNDS:-6}
# Generous per-round budget: join migration of ~30k keys plus a drain or an
# eviction wait. A round usually takes a small part of it, so the load is not
# timed: it is stopped (SIGTERM) LOAD_TAIL seconds after the last round, and
# LOAD_SECS is only its upper bound.
ROUND_BUDGET=${ROUND_BUDGET:-150}
# Every decommission round (rounds 2, 5, ...) also waits up to HEAL_BUDGET for the
# survivors' re-replication pass, on top of its ROUND_BUDGET; the load must still
# be running when the last round ends, or the miss/corrupt assertions on it say
# nothing about that round (checked after the loop).
HEAL_BUDGET=${HEAL_BUDGET:-90}
HEAL_ROUNDS=$(( (ROUNDS + 1) / 3 ))
# SCHEDULE=roll: a rolling upgrade instead of the join/decommission/kill
# cycle. Every round REPLACEs the oldest node, as an orchestrator does with
# a stop-then-start rollout (a StatefulSet's): SIGTERM it (docker stop -t 40,
# exit code must be 0), start a new node, and go on to the next round as soon
# as the new node's /readyz answers 200, then ROLL_SETTLE seconds more (0 by
# default). No wait for the membership or for the survivors' re-replication
# pass: an orchestrator gated on readiness does not wait for them either.
# ROUNDS=3 replaces every starting node once. Compare ROLL_SETTLE=0 with a
# settle longer than the windows the survivors keep open after a change (the
# re-replication forwarding window is the pass plus 60 s) to see what
# overlapping them costs.
SCHEDULE=${SCHEDULE:-cycle}
ROLL_SETTLE=${ROLL_SETTLE:-0}
case $SCHEDULE in
  cycle) ;;
  roll) HEAL_ROUNDS=0 ;;
  *) echo "SCHEDULE must be cycle or roll, got '$SCHEDULE'" >&2; exit 2 ;;
esac
# The nodes' --drain-timeout. More ROUNDS mean more keys to hand off, so a long
# run wants a larger budget; a leaver uses nearly all of it (the forwarding
# window takes what the handoff left), and docker stop -t 40 must not cut it off.
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-20}
[ "$DRAIN_TIMEOUT" -le 35 ] || { echo "DRAIN_TIMEOUT must be at most 35 (docker stop -t 40), got '$DRAIN_TIMEOUT'" >&2; exit 2; }
# How long the load goes on after the last round. A node drops the copies it
# no longer owns 120 to 150 s after a membership change (RECLAIM_GRACE and
# RECLAIM_INTERVAL in src/server.rs), so the default lets that pass run for the
# last round too before the untouched keys are checked.
LOAD_TAIL=${LOAD_TAIL:-180}
LOAD_SECS=$(( ROUNDS * (ROUND_BUDGET + ROLL_SETTLE) + HEAL_ROUNDS * HEAL_BUDGET + LOAD_TAIL + 30 ))
# Keys per oracle class and clear cycles, in proportion to ROUNDS: most turns
# are taken once per key, so a fixed number would thin out each round's share
# as ROUNDS grows. 2,000 keys and 600 cycles at ROUNDS=6.
ORACLE_N=$(( (ROUNDS * 2000 + 5) / 6 )); CLEAR_CYCLES=$(( ROUNDS * 100 ))
T(){ echo "### $(date +%T.%N | cut -c1-12) [$P] $*"; }
# Portable `timeout` (macOS has none): kill the command after N seconds.
tmo(){ perl -e 'alarm shift; exec @ARGV' "$@"; }
cleanup(){ docker rm -f $(docker ps -aq --filter "name=^/$P-") >/dev/null 2>&1; docker network rm $NET >/dev/null 2>&1; }
trap cleanup EXIT  # Ctrl-C or a failed step must not leave the run's containers behind
# A reused RUN name must not keep the previous run's node logs: the end-of-run
# capture skips files that already exist (a leaver's log is saved when it leaves).
RUN=${RUN:-$(date +%H%M%S)}; L="$E/logs/chaos-$RUN"; rm -rf "$L"; mkdir -p "$L"
cleanup; docker network create $NET >/dev/null
fail=0
disc_up $P-disc --replication-factor 2; sleep 1
live=()   # container names of live nodes, oldest first
seq_no=0
# Sets $spawned (no command substitution: a subshell would lose live/seq_no).
spawn(){ seq_no=$((seq_no+1)); spawned=$P-n$seq_no; node_up $spawned $D --drain-timeout $DRAIN_TIMEOUT --metrics-port 9100; live+=("$spawned"); echo "$spawned $(docker inspect -f "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}" $spawned)" >> "$L/ipmap.txt"; }
for _ in 1 2 3; do spawn; wait_members ${#live[@]} $D 120 || { T "FAIL: bootstrap member $spawned"; cleanup; exit 1; }; done
# BOOT_SETTLE (0 by default): seconds to wait before seeding and starting
# the loads. The bootstrap grows the ring one node at a time, and the second
# node's join, into a ring of one at R=2, displaces nobody, so the first
# node forwards writes to it for that join's whole window (60 s or more,
# accepted behaviour). Without the wait the first round's writes fall
# inside that window; with BOOT_SETTLE=70 they do not.
if [ "${BOOT_SETTLE:-0}" -gt 0 ]; then T "wait ${BOOT_SETTLE}s for the bootstrap joins' forwarding windows to close"; sleep "$BOOT_SETTLE"; fi
T "seed 30000 keys (R=2): k0..k19999 is the load's keyspace, k20000..k29999 stays untouched"
tmo 300 docker run --rm --name $P-seed --network $NET -v "$E:/w" -w /w $CLIENT python verify.py seed --addr $D,$D --n 30000 --size 256 | tail -1; [ "${PIPESTATUS[0]}" = 0 ] || { T "FAIL: verify.py seed failed or timed out (300s)"; cleanup; exit 1; }
# nanocached_node_entries, touches_total and touch_misses_total of every live node, one line per node: "<label> <node> <entries> <touches> <touch_misses>".
entries_snapshot(){ for n in "${live[@]}"; do echo "$1 $n $(docker run --rm --network $NET $CLIENT python -c "import urllib.request,sys;b=urllib.request.urlopen('http://$n:9100/metrics',timeout=5).read().decode().splitlines();print(' '.join([l.split()[1] for l in b if l.startswith(m+' ')][0] for m in ('nanocached_node_entries','nanocached_node_touches_total','nanocached_node_touch_misses_total')))" 2>/dev/null || echo "?")"; done >> "$L/entries.txt"; }
T "start the versioned writer (4 workers over s0..s19999; stopped when the last round ends)"
docker run -d --name $P-swriter --network $NET -v "$E:/w" -w /w $CLIENT python stalewrite.py --addr $D --n 20000 --workers 4 --prefix s --size 256 --settle 15 --report-every 30 >/dev/null
for _ in $(seq 1 120); do docker logs $P-swriter 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
docker logs $P-swriter 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: versioned writer did not finish seeding"; fail=1; }
T "start the touch workload (touchload.py: tk/tn/tx $ORACLE_N keys each, one burst of turns per round on SIGUSR1; stopped with the writer)"
docker run -d --name $P-touch --network $NET -v "$E:/w" -w /w $CLIENT python touchload.py --addr $D --n $ORACLE_N --workers 4 --ttl 60 --pass-secs 4 --n-short 40 --n-gap 6 --bursts $ROUNDS --burst-secs 15 --short 30 --settle 50 --report-every 30 --state logs/chaos-$RUN/touchstate.json >/dev/null
for _ in $(seq 1 120); do docker logs $P-touch 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
docker logs $P-touch 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: touch workload did not finish seeding"; fail=1; }
if [ "${DELETE_ORACLE:-0}" = 1 ]; then
  T "start the delete workload (delload.py: dx/dr $ORACLE_N keys each, one burst of turns per round on SIGUSR1; stopped with the writer)"
  docker run -d --name $P-del --network $NET -v "$E:/w" -w /w $CLIENT python delload.py --addr $D --n $ORACLE_N --workers 4 --bursts $ROUNDS --burst-secs 15 --gap-min 1 --gap-max 6 --settle 30 --report-every 30 --state logs/chaos-$RUN/delstate.json >/dev/null
  for _ in $(seq 1 120); do docker logs $P-del 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
  docker logs $P-del 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: delete workload did not finish seeding"; fail=1; }
fi
if [ "${TTL_ORACLE:-0}" = 1 ]; then
  T "start the set-with-TTL workload (ttlload.py: ts/tp $ORACLE_N keys each, TTL 20/40 s, one burst of turns per round on SIGUSR1; stopped with the writer)"
  docker run -d --name $P-ttl --network $NET -v "$E:/w" -w /w $CLIENT python ttlload.py --addr $D --n $ORACLE_N --workers 4 --ttl-short 20 --ttl-long 40 --bursts $ROUNDS --burst-secs 15 --settle 30 --report-every 30 --state logs/chaos-$RUN/ttlstate.json >/dev/null
  for _ in $(seq 1 120); do docker logs $P-ttl 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
  docker logs $P-ttl 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: set-with-TTL workload did not finish seeding"; fail=1; }
fi
if [ "${CAS_ORACLE:-0}" = 1 ]; then
  T "start the compare-and-set workload (casload.py: cc/cp $ORACLE_N keys each, two clients, one burst of turns per round on SIGUSR1; stopped with the writer)"
  docker run -d --name $P-cas --network $NET -v "$E:/w" -w /w $CLIENT python casload.py --addr $D --n $ORACLE_N --workers 4 --turns 3 --bursts $ROUNDS --burst-secs 15 --settle 30 --report-every 30 --state logs/chaos-$RUN/casstate.json --oplog logs/chaos-$RUN/casops.json >/dev/null
  for _ in $(seq 1 120); do docker logs $P-cas 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
  docker logs $P-cas 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: compare-and-set workload did not finish seeding"; fail=1; }
fi
if [ "${INCR_ORACLE:-0}" = 1 ]; then
  T "start the INCR workload (incrload.py: ia/is $ORACLE_N counters each, two clients, one burst of turns per round on SIGUSR1; stopped with the writer)"
  docker run -d --name $P-incr --network $NET -v "$E:/w" -w /w $CLIENT python incrload.py --addr $D --n $ORACLE_N --workers 4 --turns 3 --bursts $ROUNDS --burst-secs 15 --settle 30 --report-every 30 --state logs/chaos-$RUN/incrstate.json >/dev/null
  for _ in $(seq 1 120); do docker logs $P-incr 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
  docker logs $P-incr 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: INCR workload did not finish seeding"; fail=1; }
fi
if [ "${MULTI_ORACLE:-0}" = 1 ]; then
  T "start the multi-set workload (multiload.py: md/mn $ORACLE_N keys each, batches of 10, one burst of batches per round on SIGUSR1; stopped with the writer)"
  docker run -d --name $P-multi --network $NET -v "$E:/w" -w /w $CLIENT python multiload.py --addr $D --n $ORACLE_N --workers 4 --batch 10 --turns 3 --bursts $ROUNDS --burst-secs 15 --settle 30 --report-every 30 --state logs/chaos-$RUN/multistate.json ${MULTI_ARGS:-} >/dev/null
  for _ in $(seq 1 120); do docker logs $P-multi 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
  docker logs $P-multi 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: multi-set workload did not finish seeding"; fail=1; }
fi
if [ "${CLEAR_ORACLE:-0}" = 1 ]; then
  T "start the clear workload (clearload.py: $CLEAR_CYCLES cycles of 20 sets, clear, 20 sets, one burst of cycles per round on SIGUSR1; stopped with the writer)"
  docker run -d --name $P-clear --network $NET -v "$E:/w" -w /w $CLIENT python clearload.py --addr $D --cycles $CLEAR_CYCLES --k 20 --workers 4 --bursts $ROUNDS --burst-secs 15 --settle 30 --report-every 30 --state logs/chaos-$RUN/clearstate.json >/dev/null
  for _ in $(seq 1 120); do docker logs $P-clear 2>&1 | grep -q '"phase": "seeded"' && break; sleep 1; done
  docker logs $P-clear 2>&1 | grep -q '"phase": "seeded"' || { T "FAIL: clear workload did not finish seeding"; fail=1; }
fi
entries_snapshot seeded
T "start the mixed load, until ${LOAD_TAIL}s after the last round, at most ${LOAD_SECS}s (8 conns, get 70%, hedge 10ms, reconnect on error)"
load_t0=$(date +%s)
docker run -d --name $P-load --network $NET -v "$E:/w" -w /w $CLIENT python ${LOADER:-load.py} --addr $D --conns 8 --duration $LOAD_SECS --keyspace 20000 --value-size 256 --label chaos --reconnect-on-error --hedge 0.01 --report-every 30 >/dev/null
sleep 5
actions=(join decommission kill)
[ "$SCHEDULE" = roll ] && actions=(replace)
for r in $(seq 1 $ROUNDS); do
  a=${actions[$(( (r-1) % ${#actions[@]} ))]}
  t0=$(date +%s)
  docker kill -s USR1 $P-touch >/dev/null 2>&1   # this round's share of the touch loader's shorten/remove/expire turns
  [ "${DELETE_ORACLE:-0}" = 1 ] && docker kill -s USR1 $P-del >/dev/null 2>&1   # and of the delete loader's turns
  [ "${TTL_ORACLE:-0}" = 1 ] && docker kill -s USR1 $P-ttl >/dev/null 2>&1   # and of the set-with-TTL loader's turns
  [ "${CAS_ORACLE:-0}" = 1 ] && docker kill -s USR1 $P-cas >/dev/null 2>&1   # and of the compare-and-set loader's turns
  [ "${INCR_ORACLE:-0}" = 1 ] && docker kill -s USR1 $P-incr >/dev/null 2>&1   # and of the INCR loader's turns
  [ "${CLEAR_ORACLE:-0}" = 1 ] && docker kill -s USR1 $P-clear >/dev/null 2>&1   # and of the clear loader's cycles
  [ "${MULTI_ORACLE:-0}" = 1 ] && docker kill -s USR1 $P-multi >/dev/null 2>&1   # and of the multi-set loader's batches
  case $a in
    join)
      spawn; n=$spawned; T "round $r JOIN $n (members ${#live[@]})"
      wait_members ${#live[@]} $D $ROUND_BUDGET || { T "FAIL: join of $n did not complete"; fail=1; }
      ;;
    decommission)
      n=${live[0]}; live=("${live[@]:1}"); T "round $r DECOMMISSION $n (docker stop -t 40, members -> ${#live[@]})"
      # How many re-replication passes each survivor has run so far, so the
      # heal wait below can tell the pass this leave triggers from earlier ones.
      rrfile="$L/rrcount-round$r.txt"; : > "$rrfile"
      for s in "${live[@]}"; do echo "$s $(docker logs $s 2>&1 | grep -c 're-replication after membership change')" >> "$rrfile"; done
      docker stop -t 40 $n >/dev/null
      rc=$(docker inspect -f '{{.State.ExitCode}}' $n)
      T "leaver $n exited rc=$rc after $(( $(date +%s)-t0 ))s"
      [ "$rc" = 0 ] || { T "FAIL: leaver $n exit code $rc"; fail=1; }
      wait_members ${#live[@]} $D 60 || { T "FAIL: membership after decommission of $n"; fail=1; }
      docker logs -t $n > "$L/$n.log" 2>&1; docker rm $n >/dev/null
      # The leaver's own account of its drain: how long the handoff took
      # against its budget and, when the budget ran out, how many entries it
      # left behind at R=1. The WARN summary at the end covers live nodes
      # only, so this is the one place the leaver's WARN is seen.
      drain=$(python3 - "$L/$n.log" <<'PY'
import re, sys, datetime
def ts(line):
    m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\.(\d+)", line)
    return datetime.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").timestamp() + int(m.group(2)[:6].ljust(6, "0")) / 1e6
t0 = t1 = None; budget = handed = left = grace = "?"
for line in open(sys.argv[1], errors="replace"):
    if "shutdown signal received" in line:
        t0 = ts(line); m = re.search(r"budget (\d+)s", line); budget = m.group(1) if m else "?"
    elif "decommission: handed off" in line:
        t1 = ts(line); handed = re.search(r"handed off (\d+)", line).group(1)
    elif "could not be handed off" in line:
        left = re.search(r"decommission: (\d+) entr", line).group(1)
    elif "forwarding window open for" in line:
        grace = re.search(r"open for (\d+)s", line).group(1)
took = f"{t1 - t0:.1f}s" if t0 and t1 else "?"
print(f"handed off {handed} entries in {took} (budget {budget}s), left behind {left if left != '?' else 0}, forwarding window {grace}s")
PY
)
      T "leaver $n drain: $drain"
      # Retire one node at a time and let the cluster heal: the leave
      # re-ranked the leaver's keys and every survivor runs one
      # re-replication pass for it. Wait for that pass to report on every
      # survivor before the next fault, so the kill of the next round cannot
      # take the only copy of a key the leaver left behind (the drain budget
      # is a soft limit; one cell in 21 ran out of it). Bounded by
      # HEAL_BUDGET; a timeout is printed, not failed.
      hb=$(date +%s); pending=("${live[@]}")
      while [ ${#pending[@]} -gt 0 ] && [ $(( $(date +%s)-hb )) -lt ${HEAL_BUDGET:-90} ]; do
        still=()
        for s in "${pending[@]}"; do
          c=$(docker logs $s 2>&1 | grep -c 're-replication after membership change'); b=$(awk -v s="$s" '$1==s{print $2}' "$rrfile")
          [ "$c" -gt "${b:-0}" ] || still+=("$s")
        done
        pending=("${still[@]}"); [ ${#pending[@]} -eq 0 ] || sleep 1
      done
      if [ ${#pending[@]} -eq 0 ]; then T "re-replication after the leave of $n reported by every survivor $(( $(date +%s)-hb ))s after the leave"; else T "WARN: re-replication after the leave of $n not reported by ${pending[*]} within ${HEAL_BUDGET:-90}s; continuing"; fi
      ;;
    replace)
      n=${live[0]}; live=("${live[@]:1}"); T "round $r REPLACE $n (docker stop -t 40, then a new node; ROLL_SETTLE=${ROLL_SETTLE}s)"
      docker stop -t 40 $n >/dev/null
      rc=$(docker inspect -f '{{.State.ExitCode}}' $n)
      T "leaver $n exited rc=$rc after $(( $(date +%s)-t0 ))s"
      [ "$rc" = 0 ] || { T "FAIL: leaver $n exit code $rc"; fail=1; }
      docker logs -t $n > "$L/$n.log" 2>&1; docker rm $n >/dev/null
      spawn; n=$spawned; t1=$(date +%s)
      # The new node's readiness, as an orchestrator's probe sees it (one
      # probe per second, bounded by ROUND_BUDGET).
      until [ "$(docker run --rm --network $NET $CLIENT python -c "import urllib.request;print(urllib.request.urlopen('http://$n:9100/readyz',timeout=2).status)" 2>/dev/null)" = 200 ]; do
        [ $(( $(date +%s)-t1 )) -lt $ROUND_BUDGET ] || { T "FAIL: $n not ready within ${ROUND_BUDGET}s"; fail=1; break; }
        sleep 1
      done
      T "new node $n ready $(( $(date +%s)-t1 ))s after its start"
      [ "$ROLL_SETTLE" -gt 0 ] && sleep "$ROLL_SETTLE"
      ;;
    kill)
      # Kill the newest node (a join just completed, so the oldest ones hold
      # the copies the joiner was handed) and start it again: the process
      # comes back as a fresh identity, so discovery first evicts the dead
      # one (liveness) and then admits the restart as a normal join.
      n=${live[${#live[@]}-1]}; T "round $r KILL $n (SIGKILL; expect eviction to $(( ${#live[@]}-1 )) then rejoin to ${#live[@]})"
      # A SIGKILLed node loses the TRACE lines still queued for its stderr, so
      # incrtrace.py is told when each one died.
      echo "$n $(date +%s)" >> "$L/killed.txt"
      docker kill $n >/dev/null
      wait_members $(( ${#live[@]}-1 )) $D $ROUND_BUDGET || { T "FAIL: $n was not evicted"; fail=1; }
      T "evicted after $(( $(date +%s)-t0 ))s; restarting $n"
      docker start $n >/dev/null
      wait_members ${#live[@]} $D $ROUND_BUDGET || { T "FAIL: restarted $n did not rejoin"; fail=1; }
      ;;
  esac
  T "round $r done in $(( $(date +%s)-t0 ))s; live=[${live[*]}]"
  entries_snapshot "round$r-$a"
done
rounds_end=$(date +%s)
# LOAD_SECS bounds the load: it must still be running now, or the last round(s) ran without it.
if [ "$(docker inspect -f '{{.State.Running}}' $P-load 2>/dev/null)" = true ]; then
  T "load still running after the last round ($(( $(date +%s)-load_t0 ))s of ${LOAD_SECS}s)"
else
  T "FAIL: the load had already ended when the last round finished ($(( $(date +%s)-load_t0 ))s into a ${LOAD_SECS}s load): the last round(s) ran without it"; fail=1
fi
T "stop the versioned writer and the touch workload (settle 15s / 50s, then read back every key)"
tmo 300 docker stop -t 240 $P-swriter $P-touch $( [ "${DELETE_ORACLE:-0}" = 1 ] && echo $P-del ) $( [ "${TTL_ORACLE:-0}" = 1 ] && echo $P-ttl ) $( [ "${CAS_ORACLE:-0}" = 1 ] && echo $P-cas ) $( [ "${INCR_ORACLE:-0}" = 1 ] && echo $P-incr ) $( [ "${CLEAR_ORACLE:-0}" = 1 ] && echo $P-clear ) $( [ "${MULTI_ORACLE:-0}" = 1 ] && echo $P-multi ) >/dev/null
versioned=$(docker logs $P-swriter 2>&1 | grep '"phase": "checked"' | tail -1)
echo "=== versioned: ${versioned:-NO RESULT}"
docker logs $P-swriter > "$L/swriter.log" 2>&1
touched=$(docker logs $P-touch 2>&1 | grep '"phase": "checked"' | tail -1)
echo "=== touch (sdk): ${touched:-NO RESULT}"
docker logs $P-touch > "$L/touch.log" 2>&1
sleep 20; entries_snapshot final
T "per-owner raw check of the touch keys on every live node (touchcheck.py)"
nodes=$(printf "%s:8356," "${live[@]}"); nodes=${nodes%,}
tcheck=$(tmo 600 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python touchcheck.py --state logs/chaos-$RUN/touchstate.json --nodes $nodes | tail -1)
echo "=== touch (owners): ${tcheck:-NO RESULT}"
dsdk=; dcheck=
if [ "${DELETE_ORACLE:-0}" = 1 ]; then
  dsdk=$(docker logs $P-del 2>&1 | grep '"phase": "checked"' | tail -1)
  echo "=== delete (sdk): ${dsdk:-NO RESULT}"
  docker logs $P-del > "$L/del.log" 2>&1
  T "per-owner raw check of the delete keys on every live node (delcheck.py)"
  dcheck=$(tmo 600 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python delcheck.py --state logs/chaos-$RUN/delstate.json --nodes $nodes | tail -1)
  echo "=== delete (owners): ${dcheck:-NO RESULT}"
fi
tsdk=; tcheck2=
if [ "${TTL_ORACLE:-0}" = 1 ]; then
  tsdk=$(docker logs $P-ttl 2>&1 | grep '"phase": "checked"' | tail -1)
  echo "=== ttl (sdk): ${tsdk:-NO RESULT}"
  docker logs $P-ttl > "$L/ttl.log" 2>&1
  T "per-owner raw check of the set-with-TTL keys on every live node (ttlcheck.py)"
  tcheck2=$(tmo 600 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python ttlcheck.py --state logs/chaos-$RUN/ttlstate.json --nodes $nodes | tail -1)
  echo "=== ttl (owners): ${tcheck2:-NO RESULT}"
fi
csdk=; ccheck=
if [ "${CAS_ORACLE:-0}" = 1 ]; then
  csdk=$(docker logs $P-cas 2>&1 | grep '"phase": "checked"' | tail -1)
  echo "=== cas (sdk): ${csdk:-NO RESULT}"
  docker logs $P-cas > "$L/cas.log" 2>&1
  T "per-owner raw check of the compare-and-set keys on every live node (cascheck.py)"
  ccheck=$(tmo 600 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python cascheck.py --state logs/chaos-$RUN/casstate.json --nodes $nodes | tail -1)
  echo "=== cas (owners): ${ccheck:-NO RESULT}"
fi
isdk=; icheck=
if [ "${INCR_ORACLE:-0}" = 1 ]; then
  isdk=$(docker logs $P-incr 2>&1 | grep '"phase": "checked"' | tail -1)
  echo "=== incr (sdk): ${isdk:-NO RESULT}"
  docker logs $P-incr > "$L/incr.log" 2>&1
  T "per-owner raw check of the INCR counters on every live node (incrcheck.py)"
  icheck=$(tmo 600 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python incrcheck.py --state logs/chaos-$RUN/incrstate.json --nodes $nodes | tail -1)
  echo "=== incr (owners): ${icheck:-NO RESULT}"
fi
lsdk=; lcheck=
if [ "${CLEAR_ORACLE:-0}" = 1 ]; then
  lsdk=$(docker logs $P-clear 2>&1 | grep '"phase": "checked"' | tail -1)
  echo "=== clear (sdk): ${lsdk:-NO RESULT}"
  docker logs $P-clear > "$L/clear.log" 2>&1
  T "per-owner raw check of the clear keys on every live node (clearcheck.py)"
  lcheck=$(tmo 900 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python clearcheck.py --state logs/chaos-$RUN/clearstate.json --nodes $nodes | tail -1)
  echo "=== clear (owners): ${lcheck:-NO RESULT}"
fi
msdk=; mcheck=
if [ "${MULTI_ORACLE:-0}" = 1 ]; then
  msdk=$(docker logs $P-multi 2>&1 | grep '"phase": "checked"' | tail -1)
  echo "=== multi (sdk): ${msdk:-NO RESULT}"
  docker logs $P-multi > "$L/multi.log" 2>&1
  T "per-owner raw check of the multi-set keys on every live node (multicheck.py)"
  mcheck=$(tmo 600 docker run --rm --network $NET -v "$E:/w" -w /w $CLIENT python multicheck.py --state logs/chaos-$RUN/multistate.json --nodes $nodes | tail -1)
  echo "=== multi (owners): ${mcheck:-NO RESULT}"
fi
tail_left=$(( LOAD_TAIL - ($(date +%s) - rounds_end) ))
if [ "$tail_left" -gt 0 ]; then T "keep the load running ${tail_left}s more (LOAD_TAIL=${LOAD_TAIL}s after the last round)"; sleep "$tail_left"; fi
T "stop the load"
tmo 120 docker stop -t 60 $P-load >/dev/null || { T "FAIL: load did not stop in time"; fail=1; docker kill $P-load >/dev/null 2>&1; }
load=$(docker logs $P-load 2>/dev/null | grep '^{"label"' | tail -1)
echo "=== load: $load"
docker logs $P-load > "$L/load.log" 2>&1
T "verify the 10000 untouched keys (loss/corruption check)"
check=$(tmo 300 docker run --rm --name $P-check --network $NET -v "$E:/w" -w /w $CLIENT python verify.py check --addr $D,$D --start 20000 --n 10000 --size 256 | tail -1)
echo "=== check: $check"
[ -n "$check" ] || { T "FAIL: verify.py check gave no result (failed or timed out after 300s)"; fail=1; }
entries_snapshot end
evicted=$(docker logs $P-disc 2>&1 | grep -c 'WARN node evicted'); kills=$(grep -c . "$L/killed.txt" 2>/dev/null)
echo "=== discovery: abandoned=$(docker logs $P-disc 2>&1 | grep -c 'join abandoned') evicted=$evicted kills=${kills:-0}"
# Every eviction must be one of this run's kills. A live node evicted on top
# rejoins with an empty cache, and R=2 and hedged reads hide that from the load.
[ "$evicted" = "${kills:-0}" ] || { T "FAIL: discovery evicted $evicted node(s), this run killed ${kills:-0}"; fail=1; }
warns $P-disc "${live[@]}"
for f in "$L"/"$P"-n*.log; do [ -f "$f" ] && { echo "== $(basename "$f")"; grep -i "warn\|error\|panic" "$f" | sed 's/[0-9.]*:[0-9]*/X/g' | sort | uniq -c | sort -rn | head -5; }; done
echo "$check" | grep -q '"miss": 0, "corrupt": 0, "err": 0' || { T "FAIL: untouched-range verify not clean"; fail=1; }
echo "$load" | grep -q '"corrupt": 0' || { T "FAIL: load saw corrupt reads"; fail=1; }
ops=$(load_ops "$load"); secs=$(load_secs "$load"); [ "${ops:-0}" -ge $(( ${secs:-$LOAD_SECS} * ${MIN_OPS_S:-10} )) ] || { T "FAIL: load completed only ${ops:-0} ops in ${secs:-?}s (want >= ${MIN_OPS_S:-10}/s: it did not run for the whole scenario)"; fail=1; }
echo "$load" | grep -q '"miss": 0' || { T "FAIL: load saw misses"; fail=1; }
# Versioned writer: a stale key is accepted (printed above), a missing or corrupt one is not.
vbad=$(python3 -c "
import json,sys
v=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}
if not v: print('no result')
for k in ('miss','corrupt','read_err'):
  if v.get(k): print(f'{k}={v[k]}')
" "$versioned")
[ -z "$vbad" ] || { T "FAIL: versioned writer: $(echo $vbad | tr '\n' ' ')"; fail=1; }
# Touch oracle: lost copies, lingering copies of expired keys, a primary TTL other than the one touched.
tbad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for k in ('k_miss','k_corrupt','k_touch_false','n_corrupt','read_err'):
  if sdk.get(k): print(f'sdk {k}={sdk[k]}')
for k in ('corrupt','gat_miss','touch_false'):
  if sdk.get('anomalies',{}).get(k): print(f'sdk {k}={sdk[\"anomalies\"][k]}')
for k in ('k_no_owner','n_no_owner','k_missing_on_owner','k_wrong_value','n_wrong_value','k_other_reply','n_other_reply','primaries_not_one','k_ttl_missing_on_primary','k_ttl_out_of_band','n_ttl_not_removed_on_primary','x_other_reply'):
  if own.get(k): print(f'owners {k}={own[k]}')
" "$touched" "$tcheck")
[ -z "$tbad" ] || { T "FAIL: touch oracle: $(echo $tbad | tr '\n' ' ')"; fail=1; }
echo "$touched $tcheck" | grep -oE '"(n_miss|x_present|n_missing_on_owner|n_keys_with_missing_copy|x_lingering_keys|x_lingering_copies)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== touch accepted (printed, not asserted): /'; echo
if [ "${DELETE_ORACLE:-0}" = 1 ]; then
  dbad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for k in ('r_corrupt','read_err'):
  if sdk.get(k): print(f'sdk {k}={sdk[k]}')
for k in ('dr_no_owner','dr_wrong_value','dr_other_reply','x_other_reply'):
  if own.get(k): print(f'owners {k}={own[k]}')
" "$dsdk" "$dcheck")
  [ -z "$dbad" ] || { T "FAIL: delete oracle: $(echo $dbad | tr '\n' ' ')"; fail=1; }
  echo "$dsdk $dcheck" | grep -oE '"(x_present|r_miss|r_stale|x_lingering_keys|x_lingering_copies|dr_stale_on_owner|dr_keys_with_stale_copy|dr_missing_on_owner|dr_keys_with_missing_copy)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== delete accepted (printed, not asserted): /'; echo
fi
if [ "${TTL_ORACLE:-0}" = 1 ]; then
  xbad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for k in ('read_err',):
  if sdk.get(k): print(f'sdk {k}={sdk[k]}')
for k in ('early_miss','early_corrupt'):
  if sdk.get('anomalies',{}).get(k): print(f'sdk {k}={sdk[\"anomalies\"][k]}')
for k in ('ts_lingering_keys','other_reply'):
  if own.get(k): print(f'owners {k}={own[k]}')
" "$tsdk" "$tcheck2")
  [ -z "$xbad" ] || { T "FAIL: ttl oracle: $(echo $xbad | tr '\n' ' ')"; fail=1; }
  echo "$tsdk $tcheck2" | grep -oE '"(x_present|tp_lingering_keys|tp_lingering_copies)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== ttl accepted (printed, not asserted): /'; echo
fi
if [ "${CAS_ORACLE:-0}" = 1 ]; then
  cbad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for k in ('cc_vanished','cc_dup','cc_foreign','cc_head','cp_lost','cp_corrupt','cp_winner_overwritten','read_err'):
  if sdk.get(k): print(f'sdk {k}={sdk[k]}')
if sdk.get('anomalies',{}).get('chain_miss'): print(f'sdk chain_miss={sdk[\"anomalies\"][\"chain_miss\"]}')
for k in ('cc_no_owner','cc_missing_on_owner','cc_dup_on_owner','cc_head_on_owner','cc_other_reply','cp_no_owner','cp_missing_on_owner','cp_wrong_on_owner','cp_other_reply'):
  if own.get(k): print(f'owners {k}={own[k]}')
" "$csdk" "$ccheck")
  [ -z "$cbad" ] || { T "FAIL: cas oracle: $(echo $cbad | tr '\n' ' ')"; fail=1; }
  echo "$csdk $ccheck" | grep -oE '"(cc_lost_ack|cc_lost_ack_tags|cc_lost_on_owner|cc_owners_differ|cc_unfinished|cc_conflicts|cc_acked|cp_double_win)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== cas accepted (printed, not asserted): /'; echo
fi
if [ "${INCR_ORACLE:-0}" = 1 ]; then
  ibad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for c in ('a','s'):
  for k in ('vanished','corrupt','over','ret_over'):
    if sdk.get('i'+c+'_'+k): print('sdk', 'i'+c+'_'+k, sdk['i'+c+'_'+k])
  for k in ('no_owner','missing_on_owner','other_reply','over_on_owner'):
    if own.get('i'+c+'_'+k): print('owners', 'i'+c+'_'+k, own['i'+c+'_'+k])
for k in ('read_err',):
  if sdk.get(k): print('sdk', k, sdk[k])
for k in ('counter_miss','not_numeric','is_phantom'):
  if sdk.get('anomalies',{}).get(k): print('sdk', k, sdk['anomalies'][k])
" "$isdk" "$icheck")
  [ -z "$ibad" ] || { T "FAIL: incr oracle: $(echo $ibad | tr '\n' ' ')"; fail=1; }
  echo "$isdk $icheck" | grep -oE '"(ia_short|ia_lost_min|ia_dup_returns|is_short|is_lost_min|is_dup_returns|ia_short_on_owner|ia_short_on_primary|ia_short_on_replica|ia_lost_min_on_owner|ia_owners_differ|is_short_on_owner|is_short_on_primary|is_short_on_replica|is_owners_differ|is_rewind|is_restore|is_skip|acked_a|maybe_a|acked_s|maybe_s)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== incr accepted (printed, not asserted): /'; echo
fi
if [ "${CLEAR_ORACLE:-0}" = 1 ]; then
  lbad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for k in ('new_corrupt','control_miss','control_corrupt','read_err'):
  if sdk.get(k): print('sdk', k, sdk[k])
for k in ('new_wrong_value','new_other_reply','old_other_reply','ctl_no_owner','ctl_missing_on_owner','ctl_wrong_value','ctl_other_reply'):
  if own.get(k): print('owners', k, own[k])
" "$lsdk" "$lcheck")
  [ -z "$lbad" ] || { T "FAIL: clear oracle: $(echo $lbad | tr '\n' ' ')"; fail=1; }
  echo "$lsdk $lcheck" | grep -oE '"(stale_old|cycles_stale_old|stale_max_in_cycle|new_miss|cycles_new_miss|new_ok|cycles_checked|cycles_unknown|old_lingering_keys|old_lingering_copies|cycles_old_lingering|new_keys_with_missing_copy|new_missing_on_owner)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== clear accepted (printed, not asserted): /'; echo
fi
if [ "${MULTI_ORACLE:-0}" = 1 ]; then
  mbad=$(python3 -c "
import json,sys
sdk=json.loads(sys.argv[1]) if sys.argv[1].startswith('{') else {}; own=json.loads(sys.argv[2]) if sys.argv[2].startswith('{') else {}
if not sdk: print('no sdk result')
if not own: print('no owners result')
for c in ('d','n'):
  for k in ('miss','future','corrupt'):
    if sdk.get('m'+c+'_'+k): print('sdk', 'm'+c+'_'+k, sdk['m'+c+'_'+k])
  for k in ('no_owner','missing_on_owner','other_reply','corrupt_on_owner','future_on_owner'):
    if own.get('m'+c+'_'+k): print('owners', 'm'+c+'_'+k, own['m'+c+'_'+k])
if sdk.get('read_err'): print('sdk read_err', sdk['read_err'])
" "$msdk" "$mcheck")
  [ -z "$mbad" ] || { T "FAIL: multi oracle: $(echo $mbad | tr '\n' ' ')"; fail=1; }
  echo "$msdk $mcheck" | grep -oE '"(md_stale|mn_stale|md_ok|mn_ok|md_stale_on_owner|mn_stale_on_owner|md_stale_on_primary|md_stale_on_replica|md_stale_keys|mn_stale_on_primary|mn_stale_on_replica|mn_stale_keys|md_owners_differ|mn_owners_differ|batches|keys_acked|partial|wrong_node|other_err)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== multi accepted (printed, not asserted): /'; echo
fi
for c in $(docker ps -aq --filter "name=^/$P-"); do n=$(docker inspect -f "{{.Name}}" $c | tr -d /); ip=$(docker inspect -f "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}" $c); echo "$n $ip" >> "$L/ipmap.txt"; [ -f "$L/$n.log" ] || docker logs -t $c > "$L/$n.log" 2>&1; done
# A panicking task does not end the process, so the only sign of one is its line in the log.
for f in "$L"/"$P"-n*.log "$L/$P-disc.log"; do
  [ -f "$f" ] || { T "FAIL: no log at $f"; fail=1; continue; }
  p=$(grep -c 'panicked at' "$f"); [ "$p" = 0 ] || { T "FAIL: $p panic(s) in $(basename "$f"): $(grep -m1 'panicked at' "$f" | cut -c1-300)"; fail=1; }
done
# With a trace-built node (NENV="-e NANOCACHED_TRACE_PREFIX=is"), every
# applied increment of a serial key is a TRACE line in some node's log; now
# that every log is saved, count them against what the loader saw
# acknowledged (incrtrace.py). More applications than acknowledged + maybe,
# or an increment starting from a value no increment produced, is the
# evidence a phantom answer leaves on the node side. The lines a SIGKILLed
# node still had queued are lost, so the kills are passed along (killed.txt)
# and a missing line they can account for is printed, not asserted.
if [ "${INCR_ORACLE:-0}" = 1 ] && [ -f "$L/incrstate.json" ]; then
  killed_arg=(); [ -s "$L/killed.txt" ] && killed_arg=(--killed "$L/killed.txt")
  itrc=0; python3 "$E/incrtrace.py" --state "$L/incrstate.json" --logs "$L" --nodes "$P-n" ${killed_arg[@]+"${killed_arg[@]}"} > "$L/incrtrace.txt" 2>&1 || itrc=$?
  itrace=$(tail -1 "$L/incrtrace.txt")
  # A traceback is not "no TRACE lines": the evidence channel going dark must fail the run, not pass it.
  if [ "$itrc" != 0 ]; then
    T "FAIL: incrtrace.py exited $itrc (see $L/incrtrace.txt): $(echo "$itrace" | cut -c1-200)"; fail=1
  elif ! echo "$itrace" | grep -qE '^\{.*"trace_lines": [0-9]+.*"over_applied": [0-9]+.*"value_from_nowhere": [0-9]+'; then
    T "FAIL: incrtrace.py's last line is not its summary (see $L/incrtrace.txt): $(echo "$itrace" | cut -c1-200)"; fail=1
  elif [ "$(echo "$itrace" | grep -oE '"trace_lines": [0-9]+' | grep -oE '[0-9]+')" = 0 ]; then
    echo "=== incr trace: no TRACE lines (node built without the trace feature or NANOCACHED_TRACE_PREFIX does not cover is); not checked"
  else
    tbad=$(echo "$itrace" | grep -oE '"(over_applied|value_from_nowhere)": [1-9][0-9]*' | tr '\n' ' ')
    [ -z "$tbad" ] || { T "FAIL: incr trace: $tbad(details in $L/incrtrace.txt)"; fail=1; }
    echo "$itrace" | grep -oE '"(trace_lines|trace_lines_dropped|applications|acked|maybe|over_applied|under_applied|within_bounds|value_from_nowhere|value_from_nowhere_after_kill|sequence_jumps|answers_unmatched)": [0-9]+' | tr '\n' ' ' | sed 's/^/=== incr trace (asserted: over_applied, value_from_nowhere): /'; echo
  fi
fi
echo "=== entries:"; cat "$L/entries.txt"
echo "=== logs in $L"; cat "$L/ipmap.txt"
cleanup
if [ $fail = 0 ]; then T "DONE (PASS)"; else T "DONE (FAIL)"; exit 1; fi
