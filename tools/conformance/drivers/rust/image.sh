# shellcheck shell=bash
# Sourced by drivers/build.sh, run.sh and scenario.sh.
#
# RUST_CHANNEL is the toolchain the repository pins in rust-toolchain.toml
# (which Dependabot bumps): build.sh has rustup in the container install it
# and builds the driver with it, so the driver is built on the same Rust as
# the server.
#
# RUST_IMAGE is the container the driver is built and run in. It is not
# `rust:<channel>`: Docker Hub publishes that tag days after the release and
# one architecture at a time, and until the amd64 image exists an amd64 Docker
# pulls the 386 one in its place.
_toolchain="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)/rust-toolchain.toml"
RUST_CHANNEL=$(sed -n 's/^channel = "\(.*\)"$/\1/p' "$_toolchain")
[ -n "$RUST_CHANNEL" ] || { echo "no channel in $_toolchain" >&2; exit 1; }
# shellcheck disable=SC2034 # used by the scripts that source this file
RUST_IMAGE="rust:1"
unset _toolchain
