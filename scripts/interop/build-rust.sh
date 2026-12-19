#!/usr/bin/env bash
# Builds grpc-rust's interop client and server (grpc/grpc-rust interop/) at
# GRPC_RUST_COMMIT into $INTEROP_CACHE/bin/rust-interop-client and
# rust-interop-server. One binary serves both Rust stacks:
#   --codec=prost     tonic
#   --codec=protobuf  the grpc crate
# Skips the build when both binaries for that commit already exist.
#
# Needs cargo, a C++ compiler and cmake: the grpc crate's code generator
# (protoc and protoc-gen-grpc-rust) is compiled from source through the
# interop crate's `protoc-gen-grpc-rust` feature, so its protoc always matches
# the protobuf crate's version.
#
# grpc-rust does not commit a Cargo.lock, so ours is pinned in
# interop/rust/Cargo.lock and the build runs with --locked. After bumping
# GRPC_RUST_COMMIT, run with --update-lock to regenerate it.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

command -v cargo >/dev/null || die "cargo not found on PATH"

update_lock=0
[[ "${1:-}" == "--update-lock" ]] && update_lock=1

stamp="${INTEROP_BIN}/.rust-${GRPC_RUST_COMMIT}"
if ((!update_lock)) && [[ -f "${stamp}" && -x "${INTEROP_BIN}/rust-interop-client" && -x "${INTEROP_BIN}/rust-interop-server" ]]; then
  log "grpc-rust ${GRPC_RUST_REF} interop binaries already built"
  exit 0
fi

command -v cmake >/dev/null || die "cmake not found on PATH (needed to build protoc-gen-grpc-rust)"

src="${INTEROP_CACHE}/src/grpc-rust"
if [[ ! -d "${src}/.git" ]]; then
  git init -q "${src}"
  git -C "${src}" remote add origin https://github.com/grpc/grpc-rust
fi
log "fetching grpc-rust ${GRPC_RUST_REF} (${GRPC_RUST_COMMIT})"
git -C "${src}" fetch -q --depth 1 origin "${GRPC_RUST_COMMIT}"
git -C "${src}" checkout -q --force FETCH_HEAD

lock="${INTEROP_DIR}/rust/Cargo.lock"
if ((update_lock)); then
  log "regenerating ${lock}"
  (cd "${src}" && cargo generate-lockfile)
  mkdir -p "$(dirname "${lock}")"
  cp "${src}/Cargo.lock" "${lock}"
else
  cp "${lock}" "${src}/Cargo.lock"
fi

log "building grpc-rust interop client and server (release)"
(cd "${src}" && cargo build --locked --release -p interop --bins --features protoc-gen-grpc-rust)
cp "${src}/target/release/client" "${INTEROP_BIN}/rust-interop-client"
cp "${src}/target/release/server" "${INTEROP_BIN}/rust-interop-server"
rm -f "${INTEROP_BIN}"/.rust-*
touch "${stamp}"
log "grpc-rust binaries: ${INTEROP_BIN}/rust-interop-{client,server}"
