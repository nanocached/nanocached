#!/usr/bin/env bash
# Fails when README.md does not show a badge with the versions that CI tests.
# A missing badge is printed the way README.md has to hold it.
set -euo pipefail
cd "$(dirname "$0")/.."

matrix() { # <job of ci.yaml> <key of its matrix>: the versions, one per line
  awk -v job="  $1:" -v key="        $2: [" '
    /^  [^ #]/ { in_job = ($0 == job) }
    in_job && index($0, key) == 1 { print substr($0, length(key) + 1) }
  ' .github/workflows/ci.yaml | tr -d '"] ' | tr ',' '\n'
}

# A version that stands in two places: prints it, or fails when they differ.
same() { # <what it is> <version> <version>
  if [[ -z $2 || $2 != "$3" ]]; then
    echo "$1 differs or was not found: '$2' and '$3'" >&2
    exit 1
  fi
  echo "$2"
}

spring_boot_default() { # <adapter>
  sed -n "s/.*platform('org.springframework.boot:spring-boot-dependencies:\([0-9]*\.[0-9]*\).*/\1/p" \
    "adapters/$1/build.gradle"
}

rust=$(same "the Rust SDK's rust-version and the toolchain of rust-sdk-msrv" \
  "$(sed -n 's/^rust-version = "\(.*\)"/\1/p' sdk/rust/Cargo.toml)" \
  "$(sed -n '/^  rust-sdk-msrv:/,/^    steps:/ s/^      RUSTUP_TOOLCHAIN: \(.*\)\.0$/\1/p' .github/workflows/ci.yaml)")
spring_boot=$(same "the Spring Boot line of the two Spring adapters" \
  "$(spring_boot_default spring)" "$(spring_boot_default spring-boot-starter)")
spring_boot_lines() {
  matrix spring-boot-older-lines spring-boot | cut -d. -f1,2
  echo "$spring_boot"
}

status=0
badge() { # <label> <color> <logo>, the versions on standard input
  local versions message url
  versions=$(cat)
  if [[ -z $versions ]]; then
    echo "no versions found for $1"
    status=1
    return
  fi
  message=$(paste -sd'|' - <<<"$versions" | sed 's/|/%20%7C%20/g; s/+/%2B/')
  url="https://img.shields.io/badge/${1// /%20}-$message-$2?logo=$3&logoColor=white"
  if ! grep -qF "[![$1 $(paste -sd',' - <<<"$versions" | sed 's/,/, /g')]($url)]" README.md; then
    echo "README.md lacks this badge:"
    echo "[![$1 $(paste -sd',' - <<<"$versions" | sed 's/,/, /g')]($url)](https://github.com/nanocached/nanocached/actions/workflows/ci.yaml)"
    status=1
  fi
}

badge Node.js 5FA04E nodedotjs < <(matrix typescript-client node-version)
badge Python 3776AB python < <(matrix python-sdk python-version)
badge Java ED8B00 openjdk < <(matrix java-sdk java)
badge Rust 000000 rust <<<"$rust+"
badge .NET 512BD4 dotnet < <(matrix dotnet-sdk dotnet)
badge Go 00ADD8 go < <(matrix go-sdk go-version)
badge Django 092E20 django < <(matrix django-adapter django)
badge 'Spring Boot' 6DB33F springboot < <(spring_boot_lines)
exit "$status"
