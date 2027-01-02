#!/usr/bin/env bash
# Did the newest full CI run on a commit of main pass?
#   tools/full-ci-passed.sh <sha>
#
# A green CI run is not enough: a push to main that releases nothing runs no
# job, because the pull request ran them; `full-ci-ok` in ci.yaml is skipped
# then. Only runs on main count: a pull request runs its own version of
# ci.yaml, which can report anything.
#
# Exits 0 when it passed, 1 when it failed, is still running or does not exist,
# 2 when GitHub could not be asked.
set -euo pipefail

sha=${1:?usage: tools/full-ci-passed.sh <sha>}
repo=${GITHUB_REPOSITORY:-'{owner}/{repo}'}
runs=$(gh api "repos/$repo/actions/workflows/ci.yaml/runs?head_sha=$sha&branch=main&per_page=100" --jq '
  [.workflow_runs[] | select(.head_branch == "main")
    | select(.event == "push" or .event == "schedule" or .event == "workflow_dispatch")]
  | sort_by(.run_started_at) | reverse | .[] | [.id, .status, .conclusion // "none"] | @tsv') || exit 2

while IFS=$'\t' read -r id status conclusion; do
  [[ -n $id ]] || break
  if [[ $status != completed ]]; then
    echo "full CI on $sha: run $id is $status"
    exit 1
  fi
  full=$(gh api --paginate "repos/$repo/actions/runs/$id/jobs?filter=latest&per_page=100" \
    --jq '.jobs[] | select(.name == "full-ci-ok") | .conclusion') || exit 2
  if [[ $conclusion == success && $full == success ]]; then
    exit 0
  fi
  # A green run that skipped it tested nothing: an older one may have.
  if [[ $conclusion != success || $full != skipped ]]; then
    echo "full CI on $sha: run $id ended with $conclusion (full-ci-ok: ${full:-missing})"
    exit 1
  fi
done <<<"$runs"
echo "full CI on $sha: no run"
exit 1
