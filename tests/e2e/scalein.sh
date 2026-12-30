#!/bin/bash
# #124: graceful node scale-in under load. R=2, 3 nodes, mixed load;
# `docker stop -t 40` (SIGTERM + grace, like ECS stopTimeout / EKS
# terminationGracePeriodSeconds) one node -> it must decommission: hand
# its keys to their post-leave owners (U), leave membership immediately
# (V), keep forwarding during the grace window, exit 0 well inside the
# stop grace.
# PASS: leaver exit code 0 (not the SIGKILL 137), membership 3 -> 2,
# post-drain verify of all 20k keys shows 0 miss / 0 corrupt, load shows
# 0 corrupt. err_total is printed, not asserted: the moment the leaver's
# listener closes, in-flight ops on its connections fail once and the
# SDK reconnects — that blip is the "bounded dip" to eyeball, data loss
# is what must be zero.
# Images must be built from a commit with node decommission (> v0.3.0):
#   docker build --target node -t nanocached-node:dev .
#   docker build --target discovery -t nanocached-discovery:dev .
#   NODE=nanocached-node:dev DISC=nanocached-discovery:dev ./scalein.sh
export NET=e2e-scalein
E="$(cd "$(dirname "$0")" && pwd)"
source $E/cl.sh
P=nsi; D=$P-disc:8357
T(){ echo "### $(date +%T.%N | cut -c1-12) [$P] $*"; }
cleanup(){ docker rm -f $(docker ps -aq --filter "name=^/$P-") >/dev/null 2>&1; docker network rm $NET >/dev/null 2>&1; }
trap 'save_logs $P "$L"; cleanup' EXIT  # Ctrl-C or a failed step must not leave the run's containers behind
tmo(){ perl -e 'alarm shift; exec @ARGV' "$@"; }  # bounds a command to N seconds
RUN=${RUN:-$(date +%H%M%S)}; L="$E/logs/scalein-$RUN"; mkdir -p "$L"
cleanup; docker network create $NET >/dev/null
disc_up $P-disc --replication-factor 2; sleep 1
i=0; for n in a b c; do i=$((i+1)); node_up $P-$n $D --drain-timeout 20; wait_members $i $D 120 || { exit 1; }; done
T "seed 30000 keys (R=2): k0..k19999 is the load's keyspace, k20000..k29999 stays untouched for the loss check"
tmo 300 docker run --rm --name $P-seed --network $NET -v $E:/w -w /w $CLIENT python verify.py seed --addr $D,$D --n 30000 --size 256 | tail -1; [ "${PIPESTATUS[0]}" = 0 ] || { echo "FAIL: verify.py seed failed or timed out (300s)"; exit 1; }
T "start 60s mixed load (8 conns, get 70%)"
LOAD_SECS=${LOAD_SECS:-60}
fail=0
docker run -d --name $P-load --network $NET -v $E:/w -w /w $CLIENT python load.py --addr $D --conns 8 --duration $LOAD_SECS --keyspace 20000 --value-size 256 --label scalein --reconnect-on-error >/dev/null
sleep 10
T "docker stop -t 40 node a (SIGTERM; drain budget 20s)"
t0=$(date +%s)
docker stop -t 40 $P-a >/dev/null
rc=$(docker inspect -f '{{.State.ExitCode}}' $P-a)
T "leaver exited rc=$rc after $(( $(date +%s)-t0 ))s (want rc=0, well under 40s)"
wait_members 2 $D 30 || { echo "FAIL: membership did not drop 3 -> 2 within 30s of the leaver exiting"; fail=1; }
T "waiting for the load to finish"
tmo $(( LOAD_SECS + 60 )) docker wait $P-load >/dev/null || { T "FAIL: load did not finish in time"; fail=1; docker kill $P-load >/dev/null 2>&1; }
load=$(docker logs $P-load 2>/dev/null | grep '^{"label"' | tail -1)
echo "=== load: $load"
T "verify the 10000 untouched keys post-drain (loss/corruption check)"
check=$(tmo 300 docker run --rm --name $P-check --network $NET -v $E:/w -w /w $CLIENT python verify.py check --addr $D,$D --start 20000 --n 10000 --size 256 | tail -1)
echo "=== check: $check"
[ -n "$check" ] || { echo "FAIL: verify.py check gave no result (failed or timed out after 300s)"; fail=1; }
echo "=== leaver (a)"; docker logs $P-a 2>&1 | grep -i "decommission\|shutdown\|warn\|error" | head -8
echo "=== discovery"; docker logs $P-disc 2>&1 | grep -i "left\|warn\|error" | head -5
[ "$rc" = 0 ] || { echo "FAIL: leaver exit code $rc"; fail=1; }
echo "$check" | grep -q '"miss": 0, "corrupt": 0, "err": 0' || { echo "FAIL: post-drain verify not clean"; fail=1; }
echo "$load" | grep -q '"corrupt": 0' || { echo "FAIL: load saw corrupt reads"; fail=1; }
ops=$(load_ops "$load"); [ "${ops:-0}" -ge $(( LOAD_SECS * ${MIN_OPS_S:-10} )) ] || { echo "FAIL: load completed only ${ops:-0} ops in ${LOAD_SECS}s (want >= ${MIN_OPS_S:-10}/s: it did not run for the whole scenario)"; fail=1; }
# Pre-seeded keyspace + R=2 + graceful drain: reads must never miss.
echo "$load" | grep -q '"miss": 0' || { echo "FAIL: load saw misses (hit-rate dip)"; fail=1; }
if [ $fail = 0 ]; then T "DONE (PASS)"; else T "DONE (FAIL)"; exit 1; fi
