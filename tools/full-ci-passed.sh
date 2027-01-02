#!/usr/bin/env bash
# Did the newest full CI run on a commit pass? tools/full-ci-passed.sh <sha>
#
# A green CI run is not enough: a push to main that releases nothing runs no
# job, because the pull request ran them. `full-ci-ok` in ci.yaml reports only
# on a run with every job. Exits 0 when it passed, 1 when it failed or there
# is none, 2 when GitHub could not be asked.
set -euo pipefail

repo=${GITHUB_REPOSITORY:-'{owner}/{repo}'}
result=$(gh api --paginate "repos/$repo/commits/$1/check-runs?check_name=full-ci-ok&filter=all&per_page=100" \
  --jq '.check_runs[] | select(.app.slug == "github-actions" and .conclusion != "skipped")
    | [.started_at, .conclusion // .status] | @tsv') || exit 2
result=$(sort <<<"$result" | tail -1 | cut -f2)
if [[ $result != success ]]; then
  echo "full CI on $1: ${result:-no run}"
  exit 1
fi
