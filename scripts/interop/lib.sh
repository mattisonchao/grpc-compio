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
