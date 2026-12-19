#!/usr/bin/env bash
# Observability interop: the gRFC A66 metrics grpc-compio records, compared
# with gRPC C++'s OpenTelemetry plugin for the same calls.
#
#   scripts/interop/obs.sh [--cases a,b,...] [--port N] [--out DIR]
#
# It compares what each side recorded, as metric families and their label
# sets (values that depend on the run, such as the port in grpc.target, are
# normalized). For each case:
#
#   reference  gRPC C++ observability client  ->  gRPC C++ interop_server
#   client     grpc-compio interop-client      ->  gRPC C++ interop_server
#   server     gRPC C++ observability client  ->  grpc-compio interop-server
#
# - client: grpc-compio's client metrics must equal the reference client's,
#   family by family, for every family the reference has. Families only
#   grpc-compio records (grpc.client.call.duration, which C++ leaves off by
#   default) are listed, not failed.
# - server: the C++ client must record the same as in the reference (so the
#   server answered alike), and grpc-compio's server metrics must match the
#   reference client's: each call the client saw started, with the same
#   method and status, and the client's sent bytes as the server's received
#   ones and the other way around.
#
# Then, for the cases gRPC C++'s xDS interop server implements, grpc-compio's
# client calls that server (with its OpenTelemetry exporter on) and
# grpc-compio's server alike, and the two servers' metrics must match.
#
# The C++ binaries pick their own Prometheus port; it is found from the
# sockets they listen on. Needs the images of build-cpp.sh and
# build-cpp-observability.sh, and grpc-compio's interop binaries
# (cargo build --release -p grpc-compio-interop); `just interop-obs` does all
# of that.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

CPP_IMAGE="${CPP_INTEROP_IMAGE:-grpc-compio-interop-cpp:${GRPC_CPP_VERSION}}"
OBS_IMAGE="${CPP_OBS_INTEROP_IMAGE:-grpc-compio-interop-cpp-observability:${GRPC_CPP_VERSION}}"
CASES="empty_unary,large_unary,client_streaming,server_streaming,ping_pong,empty_stream,status_code_and_message,unimplemented_method"
# The cases gRPC C++'s xDS server implements (EmptyCall, UnaryCall, and an
# unimplemented method).
XDS_CASES="empty_unary,large_unary,unimplemented_method"
PORT="${PORT:-24510}"
OUT=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cases) CASES="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    -h | --help) sed -n '2,32p' "$0"; exit 0 ;;
    *) die "unknown option $1" ;;
  esac
done

for image in "${CPP_IMAGE}" "${OBS_IMAGE}"; do
  docker image inspect "${image}" >/dev/null 2>&1 || die "no image ${image}; run build-cpp.sh and build-cpp-observability.sh"
done
for bin in "${COMPIO_INTEROP_CLIENT}" "${COMPIO_INTEROP_SERVER}"; do
  [[ -x "${bin}" ]] || die "no ${bin}; run cargo build --release -p grpc-compio-interop"
done

OUT="${OUT:-$(mktemp -d "${TMPDIR:-/tmp}/grpc-compio-obs.XXXXXX")}"
mkdir -p "${OUT}"
log "results in ${OUT}"

containers=()
pids=()
cleanup() {
  for c in "${containers[@]}"; do docker kill "${c}" >/dev/null 2>&1 || true; done
  for p in "${pids[@]}"; do kill "${p}" 2>/dev/null || true; done
}
trap cleanup EXIT

# The C++ client's Prometheus text, as `family|key=value,...` lines (the form
# interop-client and interop-server write with --metrics_file): histogram
# series fold into their family, and the exporter's own labels and series go.
digest_prometheus() {
  awk '
    /^# TYPE / { type[$3] = $4; next }
    /^#/ || !/^grpc_/ { next }
    {
      name = $1; labels = ""
      i = index(name, "{")
      if (i > 0) { labels = substr(name, i + 1); sub(/}.*/, "", labels); name = substr(name, 1, i - 1) }
      fam = name
      if (!(fam in type)) { sub(/_(bucket|sum|count)$/, "", fam) }
      n = split(labels, kv, /",/)
      out = ""
      for (j = 1; j <= n; j++) {
        pair = kv[j]; gsub(/"/, "", pair)
        split(pair, p, "=")
        if (p[1] == "le" || p[1] ~ /^otel_scope_/ || p[1] ~ /^csm_/ || p[1] == "") continue
        keep[++m] = pair
      }
      # sort the kept labels
      for (a = 1; a <= m; a++) for (b = a + 1; b <= m; b++) if (keep[b] < keep[a]) { t = keep[a]; keep[a] = keep[b]; keep[b] = t }
      for (a = 1; a <= m; a++) out = out (a > 1 ? "," : "") keep[a]
      delete keep; m = 0
      print fam "|" out
    }' | sort -u
}

# Replaces the run's port in grpc.target.
normalize() { sed -E 's/(grpc_target=dns:\/\/\/[^,:]*):[0-9]+/\1:PORT/' | sort -u; }

# The TCP ports the main process of container $1 listens on: its sockets'
# inodes matched against the kernel's TCP tables (the container shares the
# host's network, so the tables list every process's sockets).
listening_ports() {
  docker exec "$1" bash -c '
    inodes=" "
    for fd in /proc/1/fd/*; do
      l=$(readlink "$fd" 2>/dev/null) || continue
      [[ $l == socket:* ]] && inodes+="${l//[^0-9]/} "
    done
    cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | while read -r _ local _ st _ _ _ _ _ inode _; do
      [[ $st == 0A && $inodes == *" $inode "* ]] && echo $((16#${local##*:}))
    done' 2>/dev/null | sort -un || true
}

# GET /metrics on port $2 from inside container $1.
get_metrics() {
  docker exec "$1" bash -c "exec 3<>/dev/tcp/127.0.0.1/$2 && printf 'GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3 && timeout 5 cat <&3" 2>/dev/null | tr -d '\r' || true
}

# Waits until container $1 serves Prometheus metrics with a `grpc_` series
# on one of its listening ports other than $2, and prints that port.
find_exporter() {
  local name="$1" not="$2"
  for _ in $(seq 1 150); do
    for port in $(listening_ports "${name}"); do
      [[ "${port}" == "${not}" ]] && continue
      local text
      text="$(get_metrics "${name}" "${port}")"
      if grep -q '^grpc_' <<<"${text}"; then
        echo "${port}"
        return 0
      fi
    done
    sleep 0.2
  done
  return 1
}

# Runs the C++ observability client for one case against port $1 and
# scrapes its metrics mid-run: the case repeats until the scrape.
cpp_client() {
  local port="$1" case="$2" name="grpc-compio-obs-client-$$-${RANDOM}"
  containers+=("${name}")
  docker run -d --rm --name "${name}" --network host "${OBS_IMAGE}" \
    observability_interop_client --server_port="${port}" --test_case="${case}" \
    --num_times=100000000 --enable_otel_plugin >/dev/null
  local exporter
  exporter="$(find_exporter "${name}" "${port}")" || { docker kill "${name}" >/dev/null 2>&1 || true; return 0; }
  sleep 0.5
  local text
  text="$(get_metrics "${name}" "${exporter}")"
  # Stopping the client cancels the call it is in the middle of, so take
  # the server's metrics first (SNAPSHOT_FROM to SNAPSHOT_TO), while every
  # call they show has ended normally.
  if [[ -n "${SNAPSHOT_FROM:-}" ]]; then
    sleep 0.3
    cp "${SNAPSHOT_FROM}" "${SNAPSHOT_TO}"
  fi
  docker kill "${name}" >/dev/null 2>&1 || true
  printf '%s\n' "${text}" | digest_prometheus | normalize
}

start_cpp_server() {
  local name="grpc-compio-obs-server-$$-${RANDOM}"
  containers+=("${name}")
  docker run -d --rm --name "${name}" --network host "${CPP_IMAGE}" interop_server --port="$1" >/dev/null
  sleep 1
}

# gRPC C++'s xDS interop server with its OpenTelemetry exporter, on port $1.
# It implements EmptyCall and UnaryCall. It takes some seconds to start
# serving, so this waits until it listens on the port.
XDS_SERVER="grpc-compio-obs-xds-server-$$"
start_xds_server() {
  containers+=("${XDS_SERVER}")
  docker run -d --rm --name "${XDS_SERVER}" --network host "${OBS_IMAGE}" \
    xds_interop_server --port="$1" --enable_csm_observability >/dev/null
  for _ in $(seq 1 300); do
    local ports
    ports="$(listening_ports "${XDS_SERVER}")"
    grep -qx "$1" <<<"${ports}" && return 0
    sleep 0.2
  done
  die "gRPC C++'s xDS server did not start serving on port $1"
}

# The server-side lines a client's lines imply: the same calls, seen from
# the server (without grpc.target, and with sent and received swapped).
as_server() {
  sed -E \
    -e 's/,?grpc_target=[^,]*//' -e 's/\|,/|/' \
    -e 's/^grpc_client_attempt_started_total/grpc_server_call_started_total/' \
    -e 's/^grpc_client_attempt_duration_seconds/grpc_server_call_duration_seconds/' \
    -e 's/^grpc_client_attempt_sent_total_compressed_message_size_bytes/grpc_server_call_rcvd_total_compressed_message_size_bytes/' \
    -e 's/^grpc_client_attempt_rcvd_total_compressed_message_size_bytes/grpc_server_call_sent_total_compressed_message_size_bytes/' \
    | grep '^grpc_server_' | sort -u
}

failed=0
report="${OUT}/report.md"
{
  echo "| Case | client | server |"
  echo "| --- | --- | --- |"
} >"${report}"

check() {
  local what="$1" want="$2" got="$3"
  if diff -u "${want}" "${got}" >"${got}.diff"; then
    echo ok
  else
    echo "FAILED (${got}.diff)"
  fi
}

IFS=',' read -r -a cases <<<"${CASES}"
cpp_port=$((PORT))
compio_port=$((PORT + 1))
start_cpp_server "${cpp_port}"

for case in "${cases[@]}"; do
  dir="${OUT}/${case}"
  mkdir -p "${dir}"
  log "${case}"

  # reference: C++ client -> C++ server
  cpp_client "${cpp_port}" "${case}" >"${dir}/reference-client.txt"
  [[ -s "${dir}/reference-client.txt" ]] || die "${case}: the C++ client recorded nothing"
  families="$(cut -d'|' -f1 "${dir}/reference-client.txt" | sort -u)"

  # client: grpc-compio client -> C++ server
  "${COMPIO_INTEROP_CLIENT}" --server_port="${cpp_port}" --test_case="${case}" \
    --metrics_file="${dir}/compio-client.raw" >"${dir}/compio-client.log" 2>&1 \
    || die "${case}: grpc-compio's client failed the case (${dir}/compio-client.log)"
  normalize <"${dir}/compio-client.raw" >"${dir}/compio-client-all.txt"
  grep -F -f <(sed 's/$/|/' <<<"${families}") "${dir}/compio-client-all.txt" >"${dir}/compio-client.txt" || true
  grep -v -F -f <(sed 's/$/|/' <<<"${families}") "${dir}/compio-client-all.txt" | cut -d'|' -f1 | sort -u >"${dir}/compio-client-extra.txt" || true
  client_result="$(check client "${dir}/reference-client.txt" "${dir}/compio-client.txt")"

  # server: C++ client -> grpc-compio server
  "${COMPIO_INTEROP_SERVER}" --port="${compio_port}" --metrics_file="${dir}/compio-server.raw" \
    >"${dir}/compio-server.log" 2>&1 &
  pid=$!
  pids+=("${pid}")
  sleep 0.5
  SNAPSHOT_FROM="${dir}/compio-server.raw" SNAPSHOT_TO="${dir}/compio-server.snapshot" \
    cpp_client "${compio_port}" "${case}" >"${dir}/cpp-client-vs-compio.txt"
  kill "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  sort -u "${dir}/compio-server.snapshot" >"${dir}/compio-server.txt"
  as_server <"${dir}/reference-client.txt" >"${dir}/server-expected.txt"
  same_client="$(check server "${dir}/reference-client.txt" "${dir}/cpp-client-vs-compio.txt")"
  server_metrics="$(check server "${dir}/server-expected.txt" "${dir}/compio-server.txt")"
  if [[ "${same_client}" == ok && "${server_metrics}" == ok ]]; then
    server_result=ok
  else
    server_result="C++ client: ${same_client}; server metrics: ${server_metrics}"
  fi

  [[ "${client_result}" == ok && "${server_result}" == ok ]] || failed=1
  echo "| ${case} | ${client_result} | ${server_result} |" >>"${report}"
done


# Server against gRPC C++'s server: grpc-compio's client makes the same calls
# to gRPC C++'s xDS server and to grpc-compio's server, and both servers must
# record the same families and label sets (the C++ server's CSM labels
# aside). Only the cases the xDS server implements.
xds_cases=()
for case in "${cases[@]}"; do
  [[ ",${XDS_CASES}," == *",${case},"* ]] && xds_cases+=("${case}")
done
if [[ ${#xds_cases[@]} -gt 0 ]]; then
  dir="${OUT}/server-vs-cpp-server"
  mkdir -p "${dir}"
  log "servers: ${xds_cases[*]}"
  xds_port=$((PORT + 2))
  start_xds_server "${xds_port}"
  "${COMPIO_INTEROP_SERVER}" --port="${compio_port}" --metrics_file="${dir}/compio-server.raw" \
    >"${dir}/compio-server.log" 2>&1 &
  pid=$!
  pids+=("${pid}")
  sleep 0.5
  for case in "${xds_cases[@]}"; do
    for port in "${xds_port}" "${compio_port}"; do
      "${COMPIO_INTEROP_CLIENT}" --server_port="${port}" --test_case="${case}" \
        >>"${dir}/compio-client.log" 2>&1 || die "${case}: grpc-compio's client failed against port ${port} (${dir}/compio-client.log)"
    done
  done
  sleep 0.5
  exporter="$(find_exporter "${XDS_SERVER}" "${xds_port}")" || die "gRPC C++'s xDS server exported no metrics"
  get_metrics "${XDS_SERVER}" "${exporter}" | digest_prometheus | normalize >"${dir}/cpp-server.txt"
  kill "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  sort -u "${dir}/compio-server.raw" >"${dir}/compio-server.txt"
  result="$(check server "${dir}/cpp-server.txt" "${dir}/compio-server.txt")"
  [[ "${result}" == ok ]] || failed=1
  {
    echo
    echo "| Servers, same calls (${xds_cases[*]}) | grpc-compio vs gRPC C++ |"
    echo "| --- | --- |"
    echo "| server metrics | ${result} |"
  } >>"${report}"
fi

extra="$(cat "${OUT}"/*/compio-client-extra.txt 2>/dev/null | sort -u | tr '\n' ' ')"
if [[ -n "${extra// /}" ]]; then
  echo >>"${report}"
  echo "Recorded by grpc-compio but not by gRPC C++'s default plugin: ${extra}" >>"${report}"
fi
cat "${report}"
exit "${failed}"
