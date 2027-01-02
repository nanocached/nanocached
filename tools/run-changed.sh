#!/usr/bin/env bash
# Checks or tests the areas (tools/changed-areas.sh) that the changes affect.
#   tools/run-changed.sh check [--staged]   # formatting and lints
#   tools/run-changed.sh fix                # the same, rewriting the formatting
#   tools/run-changed.sh test               # the tests, and the proofs in spec/
#   tools/run-changed.sh linux              # the SDKs' and adapters' tests, in Docker
#
# `check` and `fix` look at what is not committed yet (`--staged`: at what the
# commit will contain); `test` and `linux` look at everything that origin/main
# lacks. `test` already runs the server's tests in Linux.
# AREAS="go python" overrides the choice. Logs are kept in target/changed/.
# A second run of the same kind in this checkout waits for the first one.
set -euo pipefail

mode=${1:?usage: tools/run-changed.sh check [--staged] | fix | test | linux}
root=$(git rev-parse --show-toplevel)
cd "$root"
unset GIT_DIR GIT_WORK_TREE
# A lane is in the background: a prompt would stop it, not ask anybody.
export GIT_TERMINAL_PROMPT=0

# `|| return`: errexit is off inside the command substitution that calls this.
changed_files() {
  local paths=(git -c core.quotePath=false) base=HEAD
  if [[ ${2:-} == --staged ]]; then
    "${paths[@]}" diff --cached --no-renames --name-only
    return
  fi
  if [[ $mode == test || $mode == linux ]]; then
    base=$(git merge-base origin/main HEAD) || return
  fi
  "${paths[@]}" diff --no-renames --name-only "$base" || return
  "${paths[@]}" ls-files --others --exclude-standard
}

files=
if [[ -n ${AREAS:-} ]]; then
  areas=$(tr ' ' '\n' <<<"$AREAS")
  known=$(tools/changed-areas.sh --all)
  for area in $areas; do
    if ! grep -qx "$area" <<<"$known"; then
      echo "unknown area: $area (known: ${known//$'\n'/ })" >&2
      exit 2
    fi
  done
else
  files=$(changed_files "$@")
  areas=
  if [[ -n $files ]]; then
    areas=$(tools/changed-areas.sh <<<"$files")
  fi
fi
unset GIT_INDEX_FILE

case $mode in
  check | fix) kind=check ;;
  test) kind='test' ;;
  linux) kind=linux ;;
  *) echo "unknown mode: $mode" >&2; exit 2 ;;
esac
work=$root/target/changed/$kind
mkdir -p "$work"
exec 9>"$work/lock"
perl -MFcntl=:flock -e 'open my $lock, ">&=9" or die $!; flock $lock, LOCK_EX or die $!'
cores=$(getconf _NPROCESSORS_ONLN)

has() { grep -qx "$1" <<<"$areas"; }
fixing() { [[ $mode == fix ]]; }
need() { # <command> <how to get it>
  command -v "$1" >/dev/null || { echo "$1 is missing: $2"; return 1; }
}

# --- formatting and lints, one function per area

cargo_check() {
  if fixing; then cargo fmt; else cargo fmt --check; fi
  cargo clippy --all-targets --all-features -- -D clippy::all
}
check_server() { cargo_check; }
check_rust_sdk() {
  cd sdk/rust
  cargo_check
  RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --all-features
}

pnpm_check() { # <directory>
  need pnpm https://pnpm.io/installation
  cd "$1"
  pnpm install --frozen-lockfile
  if fixing; then pnpm format; else pnpm format:check; fi
  pnpm lint
  pnpm typecheck
}
check_typescript() { pnpm_check sdk/typescript; }
check_cache_manager() { pnpm_check adapters/cache-manager; }
check_keyv() { pnpm_check adapters/keyv; }

# The dev tools pinned in pyproject.toml, on the oldest supported Python.
python_env() { # <name> <directory> [requirement...]
  need uv https://docs.astral.sh/uv/
  local venv=$work/venv-$1 dir=$2
  shift 2
  uv venv --quiet --allow-existing --python 3.11 "$venv"
  uv pip install --quiet --python "$venv/bin/python" --group "$dir/pyproject.toml:dev" "$@"
  PATH=$venv/bin:$PATH
}
python_check() { # <directory>
  cd "$1"
  if fixing; then ruff format .; else ruff format --check .; fi
  ruff check .
  mypy
}
check_python() { python_env python sdk/python; python_check sdk/python; }
check_django() { python_env django adapters/django 'Django~=5.2.0'; python_check adapters/django; }

gradle_check() { # <directory>
  cd "$1"
  if fixing; then ./gradlew --quiet spotlessApply; fi
  ./gradlew --quiet check -x test
}
check_java() { gradle_check sdk/java; }
check_spring() { gradle_check adapters/spring; }
check_spring_boot_starter() { gradle_check adapters/spring-boot-starter; }
check_jcache() { gradle_check adapters/jcache; }

# Homebrew keeps an older .NET out of PATH when a newer one is installed.
dotnet_env() {
  export DOTNET_CLI_UI_LANGUAGE=en MSBUILDTERMINALLOGGER=off
  need dotnet https://dotnet.microsoft.com/download/dotnet/10.0
  if ! dotnet --list-runtimes | grep '^Microsoft.NETCore.App 10\.' >/dev/null; then
    local keg
    keg=$(brew --prefix dotnet@10 2>/dev/null || true)
    [[ -x $keg/bin/dotnet ]] || { echo 'the .NET 10 runtime is missing'; return 1; }
    export DOTNET_ROOT=$keg/libexec PATH=$keg/bin:$PATH
  fi
}
dotnet_check() { # <project>...
  dotnet_env
  local project
  for project in "$@"; do
    if fixing; then dotnet format "$project"; fi
    dotnet format "$project" --verify-no-changes
  done
}
check_dotnet() { cd sdk/dotnet; dotnet_check src/Nanocached tests/Nanocached.Tests; }
check_dotnet_adapter() {
  cd adapters/dotnet
  dotnet_check src/Nanocached.Caching tests/Nanocached.Caching.Tests
}

check_go() {
  need go https://go.dev/dl/
  cd sdk/go
  if fixing; then gofmt -w .; fi
  local unformatted
  unformatted=$(gofmt -l .)
  [[ -z $unformatted ]] || { echo "gofmt: $unformatted"; return 1; }
  go vet ./...
  GOBIN=$work/bin go install -C tools honnef.co/go/tools/cmd/staticcheck
  "$work/bin/staticcheck" ./...
}

shell_check() { # <script>...
  need shellcheck https://www.shellcheck.net
  local script
  for script in "$@"; do bash -n "$script"; done
  shellcheck -e SC1091,SC2086,SC2046,SC2155 "$@"
}
check_e2e_scripts() {
  (cd tests/e2e && shell_check ./*.sh hostile/*.sh)
  (cd tools/conformance && shell_check ./*.sh drivers/*/*.sh)
  PYTHONPYCACHEPREFIX=$work/pycache python3 -m py_compile tests/e2e/*.py tests/e2e/hostile/*.py
}
check_tools() { need shellcheck https://www.shellcheck.net; shellcheck tools/*.sh; }
check_bulkbench() { cd tools/bulkbench; cargo_check; }
check_version_badges() { tools/check-version-badges.sh; }
check_tla() { need shellcheck https://www.shellcheck.net; shellcheck spec/tla/check.sh; }
check_workflows() {
  need docker https://docs.docker.com/get-docker/
  docker run --rm -v "$root:/repo:ro" -w /repo rhysd/actionlint:1.7.12 -no-color \
    -ignore 'SC2035' -ignore 'unexpected key "queue" for "concurrency"'
  # A job that `ci-ok` does not need could fail without blocking a merge.
  local jobs needed
  jobs=$(sed -n '/^jobs:/,$ s/^  \([^ #:][^ :]*\):.*/\1/p' .github/workflows/ci.yaml | grep -vxE '(full-)?ci-ok' | sort)
  needed=$(sed -n '/^  ci-ok:/,/^    runs-on:/ s/^      - //p' .github/workflows/ci.yaml | sort)
  diff <(echo "$jobs") <(echo "$needed") || { echo 'ci-ok must need every other job of ci.yaml'; return 1; }
}

# --- tests, one function per area

rust_version() { sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml; }
checkout_id() { git hash-object --stdin <<<"$root" | cut -c1-12; }

# In Linux, where the server runs and CI tests it. The target directory is a
# volume of this checkout's own: cargo takes another checkout's build for its own.
test_server() {
  need docker https://docs.docker.com/get-docker/
  local rust image volume
  rust=$(rust_version)
  image=nanocached-test:$rust
  volume=nanocached-test-$(checkout_id)
  image=$(docker build --quiet --tag "$image" --build-arg "RUST=$rust" - <<'DOCKERFILE'
ARG RUST
FROM rust:$RUST
RUN if [ "$(uname -m)" = aarch64 ]; then os=linux-arm; else os=linux; fi \
  && curl -LsSf "https://get.nexte.st/0.9.155/$os" | tar xz -C /usr/local/cargo/bin
DOCKERFILE
  )
  docker run --rm --init -v "$root:/src:ro" -w /src \
    -v "$volume:/target" -e CARGO_TARGET_DIR=/target \
    -v nanocached-test-registry:/usr/local/cargo/registry \
    "$image" bash -euc '
      cargo build --locked --bins
      cargo nextest run --locked --no-run
      code=0
      timeout 600 /target/debug/verify-staged-join >/tmp/staged-join.log 2>&1 &
      cargo nextest run --locked --no-fail-fast --test-threads 32 --status-level fail \
        -E "not test(sim::discovery::)" || code=1
      if wait $!; then
        tail -1 /tmp/staged-join.log
      else
        cat /tmp/staged-join.log
        echo "--- failed: verify-staged-join"
        code=1
      fi
      exit "$code"'
}

test_rust_sdk() {
  cd sdk/rust
  cargo test --all-features
  cargo check --no-default-features --features tls
  cargo check --no-default-features --features compression
  cargo test --no-default-features
}

pnpm_test() { cd "$1"; pnpm install --frozen-lockfile; pnpm test; }
test_typescript() { pnpm_test sdk/typescript; }
test_cache_manager() { pnpm_test adapters/cache-manager; }
test_keyv() { pnpm_test adapters/keyv; }

# Reads shard arguments, one shard per line, and runs them at the same time.
# A shard that fails, or whose output (unittest, VSTest, Go) does not say that
# it ran a test, prints its output.
shards() { # <command that takes the shard as its last argument>...
  # shellcheck disable=SC2016 # the inner shell expands these
  tr '\n' '\0' | xargs -0 -P 8 -n 1 bash -c '
    if ! out=$("$@" 2>&1) || grep -q "no tests to run" <<<"$out" ||
      ! grep -qE "^Ran [1-9]|^Passed!|^PASS" <<<"$out"; then
      printf "%s\n" "$out" "--- failed: ${!#}"
      exit 1
    fi
    tail -3 <<<"$out"' _ "$@"
}
test_python() {
  python_env python sdk/python
  cd sdk/python
  find tests -name 'test_*.py' -exec basename {} .py \; |
    PYTHONPATH=src:tests shards python -m unittest
}
test_django() {
  python_env django adapters/django 'Django~=5.2.0'
  cd adapters/django
  PYTHONPATH=src:../../sdk/python/src python -m unittest discover -s tests
}

gradle_test() { # <directory> [gradle argument...]
  cd "$1"
  shift
  ./gradlew test "$@"
}
test_java() { gradle_test sdk/java -PtestForks=6; }
test_spring() { gradle_test adapters/spring; }
test_spring_boot_starter() { gradle_test adapters/spring-boot-starter; }
test_jcache() { gradle_test adapters/jcache; }

test_dotnet() {
  dotnet_env
  cd sdk/dotnet
  dotnet build tests/Nanocached.Tests -v q
  # The slowest classes on their own, the slowest of all in three parts, by
  # the first letter of the test's name; then everything not named before.
  local part rest=
  {
    for part in NanocachedClientTests.T NanocachedClientTests.A NanocachedClientTests. \
      OwnerTrackingTests. TolerantBootstrapTests. StaleRefreshTests. ReplicaWFollowUpTests.; do
      case $part in
        NanocachedClientTests.) echo "FullyQualifiedName~.$part$rest" ;;
        *) echo "FullyQualifiedName~.$part" ;;
      esac
      rest="$rest&FullyQualifiedName!~.$part"
    done
    echo "${rest#&}"
  } | shards dotnet test tests/Nanocached.Tests --no-build -v q --filter
}
test_dotnet_adapter() {
  dotnet_env
  cd adapters/dotnet
  dotnet test tests/Nanocached.Caching.Tests -v q
}

test_go() {
  cd sdk/go
  go vet ./...
  go test -c -o "$work/go.test" .
  "$work/go.test" -test.list . | grep '^Test' |
    awk '{ shard[NR % 8] = shard[NR % 8] "|" $0 } END { for (i in shard) print "^(" substr(shard[i], 2) ")$" }' |
    shards "$work/go.test" -test.run
}

test_e2e_scripts() {
  (cd tests/e2e && python3 incrtrace_selftest.py && python3 incrload_selftest.py)
  (cd tools/conformance && python3 member_selftest.py)
}

# --- the same tests in Linux, one function per area

# The container gets a copy of the files, so that it neither reads what was
# built for this machine nor writes to the checkout. Downloads and Cargo's
# output stay in a volume of this checkout's own. LOG_TAIL: the container's
# log goes away with it, so a failure prints all of it into the log here.
in_linux() { # <stage of linux-test.Dockerfile> <area>
  need docker https://docs.docker.com/get-docker/
  local image pnpm
  pnpm=$(sed -n 's/.*"packageManager": "pnpm@\([^"]*\)".*/\1/p' sdk/typescript/package.json)
  image=$(docker build --quiet --target "$1" --tag "nanocached-test-$1" \
    --build-arg "RUST=$(rust_version)" --build-arg "PNPM=$pnpm" - <tools/linux-test.Dockerfile)
  git ls-files -z --cached --others --exclude-standard |
    perl -0ne 'chomp; print "$_\0" if -e || -l' |
    COPYFILE_DISABLE=1 tar -c --no-xattrs --null -T - -f - |
    docker run --rm --init --interactive -w /work -e "AREAS=$2" -e LOG_TAIL=+1 \
      -v "nanocached-test-$(checkout_id)-$1:/cache" -e HOME=/cache -e CARGO_TARGET_DIR=/cache/target \
      -e GRADLE_USER_HOME=/cache/gradle -e pnpm_config_store_dir=/cache/pnpm-store \
      -v nanocached-test-registry:/usr/local/cargo/registry \
      "$image" bash -euc 'tar -xf - && git init --quiet && exec tools/run-changed.sh test </dev/null'
}
linux_rust_sdk() { in_linux rust rust_sdk; }
linux_typescript() { in_linux node typescript; }
linux_cache_manager() { in_linux node cache_manager; }
linux_keyv() { in_linux node keyv; }
linux_python() { in_linux python python; }
linux_django() { in_linux python django; }
linux_java() { in_linux java java; }
linux_spring() { in_linux java spring; }
linux_spring_boot_starter() { in_linux java spring_boot_starter; }
linux_jcache() { in_linux java jcache; }
linux_dotnet() { in_linux dotnet dotnet; }
linux_dotnet_adapter() { in_linux dotnet dotnet_adapter; }
linux_go() { in_linux go go; }

# --- proofs and models

tlc() {
  need java https://aws.amazon.com/corretto/
  TLA2TOOLS=$work/tla2tools-1.7.4.jar
  export TLA2TOOLS
  local sum=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
  if ! shasum -a 256 -c <<<"$sum  $TLA2TOOLS" >/dev/null 2>&1; then
    curl -sSfL -o "$TLA2TOOLS.part" https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar
    shasum -a 256 -c <<<"$sum  $TLA2TOOLS.part"
    mv "$TLA2TOOLS.part" "$TLA2TOOLS"
  fi
}
test_tla() { tlc; TLC_JOBS=$(((cores + 1) / 2)) TLC_WORKERS=2 spec/tla/check.sh "$TLA2TOOLS"; }
test_tla_traces() {
  tlc
  cargo test --bin nanocached-node sim::trace:: -- --ignored --skip from_the_environment
  cargo test --bin nanocached-proxy order_trace:: -- --ignored
}
test_lean() {
  need lake https://lean-lang.org/install/
  cd spec/lean
  lake exe cache get Mathlib.Data.List.Lex Mathlib.Data.List.Sort Mathlib.Order.Prod.Lex.Basic
  lake build
  lake exe hrw-vectors | diff hrw-vectors.tsv -
  lake exe proxy-order-states 1 2 | diff proxy-order-states.txt -
}
test_kani() {
  cargo kani --version >/dev/null || { echo 'Kani is missing: see spec/kani/README.md'; return 1; }
  # Only the harnesses of the changed files, when nothing else calls for Kani.
  local module modules=() others
  others=$(tools/changed-areas.sh <<<"$(grep -vE '^src/' <<<"$files")")
  if [[ -n $files ]] && ! grep -qx kani <<<"$others"; then
    if ! grep -qE '^src/cache(\.rs|/)' <<<"$files"; then
      for module in command hash_ring response; do
        if grep -qE "^src/$module(\.rs|/)" <<<"$files"; then
          modules+=(--harness "$module::verification")
        fi
      done
    fi
  fi
  cargo kani --bin nanocached-node -j --output-format terse ${modules[@]+"${modules[@]}"}
}

# --- running them

# The areas of one lane share build output, so they run one after another;
# lanes run at the same time, three at most: with more, tests that measure how
# fast a reply comes start to fail.
stop_lanes() {
  local pid
  for pid in $(jobs -rp); do kill -TERM -- "-$pid" 2>/dev/null || true; done
  exit 130
}
trap stop_lanes INT TERM HUP

run_lanes() { # <lane>...
  local lane lanes=() pid failed=0
  rm -f "$work/slots"
  mkfifo "$work/slots"
  exec 3<>"$work/slots"
  printf '\n\n\n' >&3
  # A process group for each lane, so that stop_lanes reaches what it started.
  set -m
  for lane in "$@"; do
    (
      set +m
      read -r -u 3
      trap 'echo >&3' EXIT
      failed=0
      for area in $lane; do
        if ! has "$area" || ! declare -F "${kind}_$area" >/dev/null; then continue; fi
        log=$work/$kind-$area.log
        start=$SECONDS
        # Not `if ( ... )`: a condition turns `set -e` off inside it.
        set +e
        (set -e; "${kind}_$area") >"$log" 2>&1
        code=$?
        set -e
        if [[ $code == 0 ]]; then
          echo "ok   $kind $area ($((SECONDS - start))s)"
        else
          printf '%s\n' "FAIL $kind $area ($((SECONDS - start))s), log: $log" "$(tail -n "${LOG_TAIL:-60}" "$log")" \
            "$(grep -- '^--- failed' "$log" || true)"
          failed=1
        fi
      done
      exit "$failed"
    ) 9>&- </dev/null &
    lanes+=($!)
  done
  set +m
  for pid in "${lanes[@]}"; do wait "$pid" || failed=1; done
  return "$failed"
}

languages=(server rust_sdk "typescript cache_manager keyv" "python django"
  "java spring spring_boot_starter jcache" "dotnet dotnet_adapter" go e2e_scripts version_badges bulkbench tools workflows)

for area in $areas; do
  case " ${languages[*]} tla tla_traces kani lean " in
    *" $area "*) ;;
    *) echo "no lane runs the area $area" >&2; exit 1 ;;
  esac
done

if [[ $kind == check ]]; then
  run_lanes "${languages[@]}" tla
elif [[ $kind == linux ]]; then
  for area in $areas; do
    if declare -F "linux_$area" >/dev/null; then
      run_lanes "${languages[@]}"
      exit
    fi
  done
  echo 'the changes affect no SDK or adapter (make test-changed tests the server in Linux)'
else
  # Not `run_lanes || ...`: bash would ignore every `set -e` inside it.
  set +e
  run_lanes "${languages[@]}"
  tests=$?
  # After the tests: these keep every core busy, which the timeouts in the
  # tests do not tolerate.
  run_lanes "tla tla_traces" kani lean
  proofs=$?
  exit $((tests | proofs))
fi
