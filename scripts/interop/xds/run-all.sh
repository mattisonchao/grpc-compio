#!/usr/bin/env bash
# All xDS interop cases: the client-side ones (run.sh), then the
# server-side ones (run-server.sh). Named cases go to the script that runs
# them; with none, both scripts run every case.
#
#   scripts/interop/xds/run-all.sh [CASE...]
#
# Build first: scripts/interop/xds/build.sh.
set -uo pipefail
dir="$(dirname "$0")"

client=() server=()
for c in "$@"; do
  case "${c}" in
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    go-to-compio-server-*) server+=("${c}") ;;
    *) client+=("${c}") ;;
  esac
done

rc=0
if [[ $# -eq 0 || ${#client[@]} -gt 0 ]]; then
  "${dir}/run.sh" "${client[@]}" || rc=1
fi
if [[ $# -eq 0 || ${#server[@]} -gt 0 ]]; then
  "${dir}/run-server.sh" "${server[@]}" || rc=1
fi
exit "${rc}"
