#!/usr/bin/env bash
# Runs gRPC interop test cases with one client binary against one server.
#
#   scripts/interop/run.sh [options] -- CLIENT [CLIENT_ARGS...]
#
# Each case is a separate client run, `CLIENT CLIENT_ARGS --server_host=H
# --server_port=P --test_case=CASE`, so every case gets its own pass/fail
# line and its own timeout. All official clients (C++, Go, grpc-rust) accept
# that flag form; the ORCA cases also get the service config that selects
# the client's test LB policy. Exit status is non-zero when any case fails.
#
# Options:
#   -s, --server HOST:PORT   server to test against (default localhost:10000)
#   -p, --phase LIST         comma-separated release phases whose cases run:
#                            0.1, 0.2, 0.3, 0.4, 0.7 or all (default 0.1)
#   -c, --cases LIST         run exactly these cases (overrides --phase)
#   -x, --skip LIST          leave these cases out
#   -k, --known-fail LIST    cases expected to fail (known upstream issues):
#                            reported as XFAIL and do not fail the run; an
#                            unexpected pass is reported as XPASS
#   -t, --timeout SECONDS    per-case timeout (default 120)
#   -n, --name NAME          label for the summary line (default: CLIENT)
#   -l, --list               print the case groups and exit
#   -v, --verbose            print each case's client output, not only on failure
#
# grpc-compio's own interop client and server:
#       --compio-client      use grpc-compio's interop client as CLIENT (no
#                            `-- CLIENT` needed; extra args after -- are
#                            passed to it)
#       --compio-server      start grpc-compio's interop server on the
#                            --server port first, and stop it afterwards
#   Their paths come from COMPIO_INTEROP_CLIENT and COMPIO_INTEROP_SERVER
#   (default: target/release/interop-client and interop-server). The server is
#   started as `COMPIO_INTEROP_SERVER --port=PORT --max_concurrent_streams=2`
#   (the limit max_concurrent_streams_connection_scaling needs). Cases that hold
#   more streams on one connection, such as orca_oob, fail under that limit;
#   validate.sh runs them on a server without it.
#
# Example:
#   scripts/interop/run.sh -s localhost:10000 -- interop/.cache/bin/go-interop-client
#   scripts/interop/run.sh -p 0.1,0.2 -- interop/.cache/bin/rust-interop-client --codec=prost
#   COMPIO_INTEROP_SERVER=/path/to/interop-server \
#     scripts/interop/run.sh --compio-server -- interop/.cache/bin/go-interop-client
set -uo pipefail
. "$(dirname "$0")/lib.sh"

# Cases by the release phase whose feature they test. Keep these lists in
# step with the table in interop/README.md.
CASES_0_1=(
  empty_unary cacheable_unary large_unary client_streaming server_streaming
  ping_pong empty_stream custom_metadata status_code_and_message
  special_status_message unimplemented_method unimplemented_service
  cancel_after_begin cancel_after_first_response timeout_on_sleeping_server
  rpc_soak channel_soak max_concurrent_streams_connection_scaling per_rpc_creds
)
CASES_0_2=(
  client_compressed_unary server_compressed_unary
  client_compressed_streaming server_compressed_streaming
)
# grpc-compio's own per-call credentials case, in place of per_rpc_creds
# (see validate.sh); its client runs it against any server.
CASES_0_3=(per_call_creds)
CASES_0_4=(orca_per_rpc orca_oob)
# The ORCA cases read load reports through the client's test LB policy,
# which is picked by service config, as gRPC's run_interop_tests.py does.
ORCA_SERVICE_CONFIG='{"loadBalancingConfig":[{"test_backend_metrics_load_balancer":{}}]}'
# max_concurrent_streams_connection_scaling needs the client to allow two
# connections per address (gRFC A105), as the test description says.
SCALING_SERVICE_CONFIG='{"connectionScaling":{"maxConnectionsPerSubchannel":2}}'
case_args() {
  case "$1" in
    orca_per_rpc|orca_oob) echo "--service_config_json=${ORCA_SERVICE_CONFIG}" ;;
    max_concurrent_streams_connection_scaling) echo "--service_config_json=${SCALING_SERVICE_CONFIG}" ;;
  esac
}
# Needs Google Cloud credentials: a separate job.
CASES_0_7=(
  compute_engine_creds jwt_token_creds oauth2_auth_token
  google_default_credentials compute_engine_channel_credentials
)
PHASES=(0.1 0.2 0.3 0.4 0.7)

usage() { sed -n '2,/^set -uo/{/^set -uo/d;s/^# \{0,1\}//;p}' "$0"; }

phase_cases() {
  local var="CASES_${1//./_}[@]"
  [[ -n "${!var+x}" ]] || { echo "unknown phase: $1 (known: ${PHASES[*]})" >&2; return 1; }
  printf '%s\n' "${!var}"
}

split_csv() { tr ',' '\n' <<<"$1" | sed '/^$/d'; }

server=localhost:10000
phase=0.1
cases_csv=""
skip_csv=""
known_csv=""
timeout_s=120
name=""
verbose=0
compio_client=0
compio_server=0

while (($#)); do
  case "$1" in
    -s|--server) server="$2"; shift 2 ;;
    -p|--phase) phase="$2"; shift 2 ;;
    -c|--cases) cases_csv="$2"; shift 2 ;;
    -x|--skip) skip_csv="$2"; shift 2 ;;
    -k|--known-fail) known_csv="$2"; shift 2 ;;
    -t|--timeout) timeout_s="$2"; shift 2 ;;
    -n|--name) name="$2"; shift 2 ;;
    -v|--verbose) verbose=1; shift ;;
    --compio-client) compio_client=1; shift ;;
    --compio-server) compio_server=1; shift ;;
    -l|--list)
      for p in "${PHASES[@]}"; do echo "${p}: $(phase_cases "$p" | paste -sd' ' -)"; done
      exit 0 ;;
    -h|--help) usage; exit 0 ;;
    --) shift; break ;;
    *) echo "unknown option: $1 (see --help)" >&2; exit 2 ;;
  esac
done
if ((compio_client)); then
  [[ -x "${COMPIO_INTEROP_CLIENT}" ]] || die "grpc-compio interop client not found at ${COMPIO_INTEROP_CLIENT}; set COMPIO_INTEROP_CLIENT"
  set -- "${COMPIO_INTEROP_CLIENT}" "$@"
fi
(($#)) || { echo "missing CLIENT after --" >&2; usage >&2; exit 2; }
client=("$@")
name="${name:-$(basename "$1")}"

host="${server%:*}"
port="${server##*:}"
host="${host#[}"; host="${host%]}"
[[ "${port}" =~ ^[0-9]+$ ]] || { echo "bad --server '${server}', want HOST:PORT" >&2; exit 2; }

server_pid=""
if ((compio_server)); then
  [[ -x "${COMPIO_INTEROP_SERVER}" ]] || die "grpc-compio interop server not found at ${COMPIO_INTEROP_SERVER}; set COMPIO_INTEROP_SERVER"
  server_log="${INTEROP_CACHE}/logs/compio-server-${port}.log"
  mkdir -p "$(dirname "${server_log}")"
  "${COMPIO_INTEROP_SERVER}" --port="${port}" --max_concurrent_streams=2 >"${server_log}" 2>&1 &
  server_pid=$!
  trap 'kill "${server_pid}" 2>/dev/null' EXIT
  deadline=$((SECONDS + 30))
  until (exec 3<>"/dev/tcp/${host}/${port}") 2>/dev/null; do
    if ! kill -0 "${server_pid}" 2>/dev/null || ((SECONDS >= deadline)); then
      tail -n 20 "${server_log}" >&2
      die "grpc-compio interop server did not start on port ${port}; see ${server_log}"
    fi
    sleep 0.2
  done
fi

# Resolve the case list.
cases=()
if [[ -n "${cases_csv}" ]]; then
  mapfile -t cases < <(split_csv "${cases_csv}")
else
  [[ "${phase}" == all ]] && phase="$(IFS=,; echo "${PHASES[*]}")"
  while read -r p; do
    mapfile -t -O "${#cases[@]}" cases < <(phase_cases "$p") || exit 2
  done < <(split_csv "${phase}")
fi
declare -A skip=() known=()
while read -r c; do skip[$c]=1; done < <(split_csv "${skip_csv}")
while read -r c; do known[$c]=1; done < <(split_csv "${known_csv}")

out="$(mktemp)"
stop_server() { [[ -n "${server_pid}" ]] && { kill "${server_pid}"; wait "${server_pid}"; } 2>/dev/null; }
trap 'rm -f "${out}"; stop_server' EXIT

pass=0 fail=0 xfail=0 xpass=0 skipped=0
failed=()
echo "== ${name} -> ${host}:${port}"
for c in "${cases[@]}"; do
  if [[ -n "${skip[$c]:-}" ]]; then
    printf '  SKIP   %s\n' "$c"; skipped=$((skipped + 1)); continue
  fi
  mapfile -t extra < <(case_args "$c")
  start=$(date +%s%N)
  timeout --kill-after=10 "${timeout_s}" \
    "${client[@]}" --server_host="${host}" --server_port="${port}" --test_case="$c" \
    "${extra[@]}" >"${out}" 2>&1
  rc=$?
  ms=$(( ($(date +%s%N) - start) / 1000000 ))
  secs="$((ms / 1000)).$(( (ms % 1000) / 100 ))"
  note=""
  ((rc == 124 || rc == 137)) && note=", timed out after ${timeout_s}s"
  if ((rc == 0)); then
    if [[ -n "${known[$c]:-}" ]]; then
      printf '  XPASS  %s (%ss) - listed as a known failure but passed\n' "$c" "${secs}"; xpass=$((xpass + 1))
    else
      printf '  PASS   %s (%ss)\n' "$c" "${secs}"; pass=$((pass + 1))
    fi
    ((verbose)) && sed 's/^/         | /' "${out}"
  else
    if [[ -n "${known[$c]:-}" ]]; then
      printf '  XFAIL  %s (%ss, exit %d%s)\n' "$c" "${secs}" "${rc}" "${note}"; xfail=$((xfail + 1))
      ((verbose)) && sed 's/^/         | /' "${out}"
    else
      printf '  FAIL   %s (%ss, exit %d%s)\n' "$c" "${secs}" "${rc}" "${note}"; fail=$((fail + 1))
      failed+=("$c")
      if ((verbose)); then sed 's/^/         | /' "${out}"; else tail -n 15 "${out}" | sed 's/^/         | /'; fi
    fi
  fi
done

summary="${name} -> ${host}:${port}: ${pass} passed, ${fail} failed"
((xfail)) && summary+=", ${xfail} known failures"
((xpass)) && summary+=", ${xpass} unexpectedly passed"
((skipped)) && summary+=", ${skipped} skipped"
echo "== ${summary}"
((fail)) && echo "== failed: ${failed[*]}"
((fail == 0))
