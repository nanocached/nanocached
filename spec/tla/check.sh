#!/usr/bin/env bash
set -euo pipefail

jar=${1:?usage: $0 /path/to/tla2tools.jar}
dir=$(cd "$(dirname "$0")" && pwd)
# TLC's worker threads: every core by default. A count in TLC_WORKERS
# overrides it.
workers=${TLC_WORKERS:-auto}
# Configurations checked at the same time.
jobs=${TLC_JOBS:-1}
meta=$(mktemp -d)
trap 'rm -rf "$meta"' EXIT

expected=$(
  sed -n '/^## Configurations/,$p' "$dir/README.md" |
    awk -F'|' 'NR > 4 && NF > 4 {
      spec = $2; gsub(/[ `]/, "", spec)
      outcome = $4; gsub(/^ +| +$|`/, "", outcome)
      n = split($3, names, ",")
      for (i = 1; i <= n; i++) {
        name = names[i]; gsub(/[ `]/, "", name); print name "\t" outcome "\t" spec
      }
    }'
)

# shellcheck disable=SC2329 # run by xargs below
check() { # <configuration file>
  local name want spec out got
  name=$(basename "$1" .cfg)
  want=$(awk -F'\t' -v n="$name" '$1 == n { print $2 }' <<<"$expected")
  spec=$(awk -F'\t' -v n="$name" '$1 == n { print $3 }' <<<"$expected")
  if [[ -z $want ]]; then
    echo "FAIL $name: not in the Configurations table of README.md"
    return 1
  fi
  out=$(java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -deadlock -workers "$workers" \
    -metadir "$meta/$name" -config "$1" "$dir/$spec.tla" 2>&1 || true)
  if grep -q 'Model checking completed. No error has been found.' <<<"$out"; then
    got="no violation"
  elif got=$(grep -oE 'Invariant [A-Za-z]+ is violated' <<<"$out"); then
    got=$(awk '{ print $2 " violated" }' <<<"$got")
  else
    got="no verdict"
  fi
  if [[ $got != "$want" ]]; then
    printf '%s\n' "FAIL $name: expected '$want', got '$got'" "$(tail -20 <<<"$out")"
    return 1
  fi
  echo "ok   $name: $got"
}
export -f check
export jar dir workers meta expected

status=0
# shellcheck disable=SC2016 # the inner shell expands $1
# In reverse, so that Membership.tla's configurations, the slowest, start early.
printf '%s\0' "$dir"/*.cfg | sort -rz |
  xargs -0 -P "$jobs" -n 1 bash -c 'check "$1"' _ || status=1

while IFS=$'\t' read -r name _ _; do
  if [[ ! -f "$dir/$name.cfg" ]]; then
    echo "FAIL $name: listed in README.md but $name.cfg does not exist"
    status=1
  fi
done <<<"$expected"

exit "$status"
