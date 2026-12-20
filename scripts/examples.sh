#!/usr/bin/env bash
# Builds every skill crate (skills/*/Cargo.toml) and runs each runnable
# example the way its docs say to, checking what it prints. CI runs it (the
# `examples` job), so the examples in the skills keep working.
#
#   scripts/examples.sh            # build, then run every example
#   scripts/examples.sh --no-build # run what is already built
#
# Each example binary must be in the table below: a new skills bin without
# an entry fails the run, so it can't go untested. The servers listen on the
# fixed ports their docs name ([::1]:50051, [::1]:10000, 127.0.0.1:50061-3),
# so the pairs run one after another. Every run is bounded by a timeout.
set -euo pipefail
cd "$(dirname "$0")/.."

# Seconds a client may take, retries included, before it fails.
CLIENT_TIMEOUT=${EXAMPLES_CLIENT_TIMEOUT:-60}

# Every runnable example: `bin` → how it runs. `server`: started in the
# background for its client. `client <server> <expected text>`: run (retried
# until its server is up) and must print the text. `alone <expected text>`:
# runs by itself.
declare -A RUN=(
  [helloworld-server]="server"
  [helloworld-client]="client helloworld-server RESPONSE="
  [routeguide-server]="server"
  [routeguide-client]="client routeguide-server SUMMARY"
  [lb-backends]="server"
  [lb-client]="client lb-backends calls"
  [custom-transport]="alone RESPONSE="
  [migrating-from-tonic]="alone per_core: ok"
)

# Extra argument lists a client also runs with (one per line), with the
# text each must print.
declare -A EXTRA=(
  [lb-client]=$'[{"pick_first": {}}]\t30 calls\n[{"ring_hash_experimental": {"requestHashHeader": "x-user"}}]\t30 calls'
)

die() { echo "examples: $*" >&2; exit 1; }

# The skill crates and their bins, from the manifests.
packages=()
bins=()
for manifest in skills/*/Cargo.toml; do
  packages+=("$(sed -n 's/^name = "\(.*\)"/\1/p' "$manifest" | head -1)")
  while read -r bin; do bins+=("$bin"); done < <(
    awk '/^\[\[bin\]\]/ { inbin = 1; next } /^\[/ { inbin = 0 }
         inbin && /^name = / { gsub(/"/, "", $3); print $3 }' "$manifest")
done
[ ${#packages[@]} -gt 0 ] || die "no skill crates under skills/"

for bin in "${bins[@]}"; do
  [ -n "${RUN[$bin]:-}" ] || die "skills bin \`$bin\` has no entry in scripts/examples.sh's table; add how to run it"
done
for bin in "${!RUN[@]}"; do
  printf '%s\n' "${bins[@]}" | grep -qx "$bin" || die "the table names \`$bin\`, which no skill crate builds"
done

pkg_args=()
for p in "${packages[@]}"; do pkg_args+=(-p "$p"); done
if [ "${1:-}" != "--no-build" ]; then
  echo "== building ${packages[*]}"
  cargo build "${pkg_args[@]}" --all-targets
fi
target_dir=$(cargo metadata --format-version 1 --no-deps |
  sed -n 's/.*"target_directory":"\([^"]*\)".*/\1/p')
[ -n "$target_dir" ] || die "cargo metadata named no target directory"
bindir="$target_dir/debug"

logs=$(mktemp -d)
server_pid=""
stop_server() {
  if [ -n "$server_pid" ]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=""
  fi
}
trap 'stop_server; rm -rf "$logs"' EXIT

# run_client <bin> <expected> [args...]: retried until it succeeds and
# prints <expected>, or CLIENT_TIMEOUT passes.
run_client() {
  local bin=$1 expected=$2
  shift 2
  local deadline=$((SECONDS + CLIENT_TIMEOUT)) out="$logs/$bin.out"
  while :; do
    if timeout 20 "$bindir/$bin" "$@" >"$out" 2>&1 && grep -qF -- "$expected" "$out"; then
      sed 's/^/    /' "$out"
      return 0
    fi
    if [ -n "$server_pid" ] && ! kill -0 "$server_pid" 2>/dev/null; then
      break
    fi
    [ $SECONDS -lt $deadline ] || break
    sleep 0.5
  done
  echo "examples: $bin $* failed (expected \`$expected\`); its last output:" >&2
  sed 's/^/    /' "$out" >&2
  [ -z "${server_log:-}" ] || { echo "  server output:" >&2; sed 's/^/    /' "$server_log" >&2; }
  return 1
}

failed=0
for bin in $(printf '%s\n' "${!RUN[@]}" | sort); do
  read -r kind rest <<<"${RUN[$bin]}"
  case $kind in
    server) ;;
    alone)
      echo "== $bin"
      server_log=""
      run_client "$bin" "$rest" || failed=1
      ;;
    client)
      read -r server expected <<<"$rest"
      echo "== $server + $bin"
      server_log="$logs/$server.out"
      "$bindir/$server" >"$server_log" 2>&1 &
      server_pid=$!
      run_client "$bin" "$expected" || failed=1
      while IFS=$'\t' read -r args want; do
        [ -n "$args" ] || continue
        echo "== $bin $args"
        run_client "$bin" "$want" "$args" || failed=1
      done <<<"${EXTRA[$bin]:-}"
      stop_server
      ;;
    *) die "bad table entry for $bin: ${RUN[$bin]}" ;;
  esac
done

[ $failed -eq 0 ] || die "some examples failed"
echo "examples: all ran"
