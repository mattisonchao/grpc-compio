# Shared helpers for scripts/interop/*.sh. Source it; do not run it.

INTEROP_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
INTEROP_DIR="${INTEROP_ROOT}/interop"

# shellcheck source=../../interop/versions.env
. "${INTEROP_DIR}/versions.env"

# Where downloaded sources, built binaries and tools live. Outside git
# (interop/.gitignore), and overridable so CI can cache it.
INTEROP_CACHE="${INTEROP_CACHE:-${INTEROP_DIR}/.cache}"
INTEROP_BIN="${INTEROP_CACHE}/bin"
mkdir -p "${INTEROP_BIN}"

log() { printf ':: %s\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

# grpc-compio's own interop client and server. Point these at the built
# binaries to plug them into run.sh (--compio-client, --compio-server) and
# validate.sh (the `compio` implementation). Both take the same flags as the
# official interop binaries.
COMPIO_INTEROP_CLIENT="${COMPIO_INTEROP_CLIENT:-${INTEROP_ROOT}/target/release/interop-client}"
COMPIO_INTEROP_SERVER="${COMPIO_INTEROP_SERVER:-${INTEROP_ROOT}/target/release/interop-server}"
# The steered server of steer.sh (routes by x-route-key over several slots).
COMPIO_STEER_SERVER="${COMPIO_STEER_SERVER:-${INTEROP_ROOT}/target/release/interop-steer-server}"
