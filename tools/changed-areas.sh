#!/usr/bin/env bash
# Prints the areas of the repository that a list of changed files affects.
#   git diff --name-only HEAD | tools/changed-areas.sh
#   tools/changed-areas.sh --all
#
# An area is what one CI job checks. Each pattern names the paths its job
# reads: an adapter also reads the SDK it builds against, and the server's
# tests include docs/protocol.html and spec/lean/hrw-vectors.tsv. A job that
# starts reading a new path needs that path added here. The `changes` job in
# .github/workflows/ci.yaml and tools/run-changed.sh both use this list.
set -euo pipefail

if [[ ${1:-} == --all ]]; then
  all=true
  files=
else
  all=false
  files=$(cat)
fi

# Read by every job: the workflow, this file, and the formatting rules several
# of the format checks take from the repository root.
every='^(\.github/workflows/ci\.yaml|tools/changed-areas\.sh|\.editorconfig)$'
server='^(src/|tests/[^/]+\.rs$|Cargo\.(toml|lock)$|rust-toolchain\.toml$|clippy\.toml$|\.cargo/|Makefile$|docs/protocol\.html$|spec/lean/hrw-vectors\.tsv$)'

area() { # <name> <pattern of the paths it reads>
  local code=0
  $all || grep -qE "$every|$2" <<<"$files" || code=$?
  case $code in
    0) echo "$1" ;;
    1) ;;
    *) return "$code" ;;
  esac
}

area server "$server"
# src/cache.rs: the harnesses in command.rs build its types.
area kani '^(src/(cache|command|hash_ring|response)\.rs|src/(cache|command|hash_ring)/|Cargo\.(toml|lock)$|rust-toolchain\.toml$)'
area tla '^spec/tla/'
area tla_traces "$server|^spec/tla/"
area lean '^spec/lean/'
area typescript '^sdk/typescript/'
area cache_manager '^(sdk/typescript|adapters/cache-manager)/'
area keyv '^(sdk/typescript|adapters/keyv)/'
area python '^(sdk/python|sdk/rust/tests/fixtures)/'
area django '^(sdk/python|adapters/django)/'
area java '^sdk/java/'
area spring '^(sdk/java|adapters/spring)/'
area spring_boot_starter '^(sdk/java|adapters/spring|adapters/spring-boot-starter)/'
area jcache '^(sdk/java|adapters/jcache)/'
area dotnet '^(sdk/dotnet/|global\.json$)'
area dotnet_adapter '^(sdk/dotnet/|adapters/dotnet/|global\.json$)'
area go '^sdk/go/'
area rust_sdk '^(sdk/rust/|rust-toolchain\.toml$)'
area e2e_scripts '^(tests/e2e|tools/conformance)/'
# What tools/check-version-badges.sh compares.
area version_badges '^(README\.md|sdk/rust/Cargo\.toml|adapters/(spring|spring-boot-starter)/build\.gradle|tools/check-version-badges\.sh)$'
area bulkbench '^(tools/bulkbench/|rust-toolchain\.toml$)'
area tools '^tools/[^/]+\.sh$'
area workflows '^\.github/workflows/'
