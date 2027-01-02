#!/usr/bin/env bash
# Prints true when a shipped component's version differs between two commits,
# else false: tools/is-release.sh <from> <to>
# The Go SDK's version stands only in its changelog, as a new heading.
set -euo pipefail

changes=$(git diff --unified=0 "$1" "$2" -- Cargo.toml CHANGELOG.md \
  'sdk/*/CHANGELOG.md' 'adapters/*/CHANGELOG.md' \
  'sdk/*/Cargo.toml' 'sdk/*/pyproject.toml' 'sdk/*/build.gradle' 'sdk/*/package.json' 'sdk/*.csproj' \
  'adapters/*/pyproject.toml' 'adapters/*/build.gradle' 'adapters/*/package.json' 'adapters/*.csproj')
if grep -qE '^\+(version = |  "version": | *<Version>|## \[[0-9])' <<<"$changes"; then
  echo true
else
  echo false
fi
