#!/bin/bash
E=${E:-"$(cd "$(dirname "$0")" && pwd)"}
# Env-overridable so scenarios needing newer builds can point at locally
# built images (docker build --target node -t nanocached-node:dev . etc.).
# The defaults are those :dev tags, the ones the scenario headers ask for, so a
# forgotten NODE/DISC/PROXY fails at once on an image that is not built instead
# of silently running an old release.
NODE=${NODE:-nanocached-node:dev}; DISC=${DISC:-nanocached-discovery:dev}; PROXY=${PROXY:-nanocached-proxy:dev}
NET=${NET:-e2e-b}
CLIENT=${CLIENT:-e2e-client}
disc_up(){ local n=$1; shift; docker run -d --name $n --network $NET ${DENV} $DISC --host 0.0.0.0 --port 8357 "$@" >/dev/null; }
node_up(){ local n=$1; local d=$2; shift 2; docker run -d --name $n --network $NET ${NENV} $NODE --host 0.0.0.0 --port 8356 --discovery $d "$@" >/dev/null; }
proxy_up(){ local n=$1; local d=$2; shift 2; docker run -d --name $n --network $NET ${PENV} $PROXY --host 0.0.0.0 --port 8358 --discovery $d "$@" >/dev/null; }
members(){ docker run --rm --network $NET -v $E:/w $CLIENT python disc.py ${1:-b-disc:8357} ${2:-}; }
wait_members(){
  local want=$1 d=${2:-b-disc:8357} to=${3:-120} t0=$(date +%s)
  while :; do c=$(members $d 2>/dev/null | head -1 | sed -n 's/count=\([0-9]*\).*/\1/p'); [ "$c" = "$want" ] && { echo "members=$want after $(( $(date +%s)-t0 ))s"; return 0; }
    [ $(( $(date +%s)-t0 )) -gt $to ] && { echo "TIMEOUT waiting members=$want (got $c)"; return 1; }; sleep 1; done; }
load(){
  local l=$1; shift
  docker run --rm --name load-$l --network $NET -v $E:/w $CLIENT python load.py --label $l "$@" > $E/logs/$l.json 2> $E/logs/$l.progress; }
summ(){ python3 -c "
import json,sys;d=json.loads([l for l in open('$E/logs/$1.json') if l.startswith('{\"label\"')][-1]);print({k:d[k] for k in ('ops','ops_s','get','set','miss','corrupt','err_total','errors','sdk_stats') if k in d})"; }
warns(){ for c in "$@"; do echo "== $c"; docker logs $c 2>&1 | grep -v "accepted connection" | grep -i "warn\|error\|panic" | sed 's/[0-9.]*:[0-9]*:/X:/' | sort | uniq -c | sort -rn | head -8; done; }
# "ops" of a load.py summary line (empty when the argument is not one). The
# scripts assert it is at least MIN_OPS_S (10) per second of load, so a loader
# that never started or died early cannot pass on "miss": 0 / "corrupt": 0.
load_ops(){ echo "$1" | grep -oE '"ops": [0-9]+' | head -1 | grep -oE '[0-9]+'; }
# "secs" of the same line: how long the load really ran (a load stopped with
# SIGTERM runs shorter than its --duration).
load_secs(){ echo "$1" | grep -oE '"secs": [0-9]+' | head -1 | grep -oE '[0-9]+'; }
# Saves the log of every container whose name starts with "$1-" to directory
# $2, except the ones already there. For an EXIT trap, before the cleanup, so
# a run that stops early leaves its logs too.
save_logs(){ local c n; mkdir -p "$2"
  for c in $(docker ps -aq --filter "name=^/$1-"); do n=$(docker inspect -f '{{.Name}}' $c | tr -d /); [ -f "$2/$n.log" ] || docker logs -t $c > "$2/$n.log" 2>&1; done; }
