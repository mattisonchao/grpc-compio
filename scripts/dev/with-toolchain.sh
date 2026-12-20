#!/usr/bin/env bash
# Runs a command with a given Rust toolchain's cargo, rustc and rustdoc:
#
#   scripts/dev/with-toolchain.sh nightly-2026-12-01 cargo public-api ...
#
# `cargo +<toolchain>` needs the rustup proxy. With rustup installed this sets
# RUSTUP_TOOLCHAIN, which the proxy reads; without it (machines with only
# $RUSTUP_HOME/toolchains, or a Nix cargo first on PATH) it puts the
# toolchain's bin directory first on PATH.
set -euo pipefail
[ $# -ge 2 ] || { echo "usage: $0 <toolchain> <command> [args...]" >&2; exit 2; }
toolchain=$1
shift
if command -v rustup >/dev/null 2>&1; then
  rustup which --toolchain "$toolchain" cargo >/dev/null 2>&1 \
    || { echo "needs the $toolchain toolchain: rustup toolchain install $toolchain --profile minimal" >&2; exit 1; }
  export RUSTUP_TOOLCHAIN=$toolchain
else
  home=${RUSTUP_HOME:-$HOME/.rustup}
  # rustup names a toolchain directory <name>-<host triple>.
  host=$(rustc -vV 2>/dev/null | sed -n "s/^host: //p" || true)
  bin=
  for dir in "$home/toolchains/$toolchain" ${host:+"$home/toolchains/$toolchain-$host"}; do
    if [ -x "$dir/bin/cargo" ]; then bin=$dir/bin; break; fi
  done
  [ -n "$bin" ] || { echo "needs the $toolchain toolchain: no rustup, and no $home/toolchains/$toolchain-${host:-<host>}" >&2; exit 1; }
  export PATH="$bin:$PATH" RUSTC="$bin/rustc" RUSTDOC="$bin/rustdoc"
fi
exec "$@"
