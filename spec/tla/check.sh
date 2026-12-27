#!/usr/bin/env bash
set -euo pipefail

jar=${1:?usage: $0 /path/to/tla2tools.jar}
dir=$(cd "$(dirname "$0")" && pwd)
# TLC's worker threads: every core by default. A count in TLC_WORKERS
# overrides it.
workers=${TLC_WORKERS:-auto}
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

status=0
for cfg in "$dir"/*.cfg; do
  name=$(basename "$cfg" .cfg)
  want=$(awk -F'\t' -v n="$name" '$1 == n { print $2 }' <<<"$expected")
  spec=$(awk -F'\t' -v n="$name" '$1 == n { print $3 }' <<<"$expected")
  if [[ -z $want ]]; then
    echo "FAIL $name: not in the Configurations table of README.md"
    status=1
    continue
  fi
  out=$(java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -deadlock -workers "$workers" \
    -metadir "$meta/$name" -config "$cfg" "$dir/$spec.tla" 2>&1 || true)
  if grep -q 'Model checking completed. No error has been found.' <<<"$out"; then
    got="no violation"
  elif got=$(grep -oE 'Invariant [A-Za-z]+ is violated' <<<"$out"); then
    got=$(awk '{ print $2 " violated" }' <<<"$got")
  else
    got="no verdict"
  fi
  if [[ $got == "$want" ]]; then
    echo "ok   $name: $got"
  else
    echo "FAIL $name: expected '$want', got '$got'"
    echo "$out" | tail -20
    status=1
  fi
done

while IFS=$'\t' read -r name _ _; do
  if [[ ! -f "$dir/$name.cfg" ]]; then
    echo "FAIL $name: listed in README.md but $name.cfg does not exist"
    status=1
  fi
done <<<"$expected"

exit "$status"
