# Control-plane helpers for xDS interop runs. Source it; do not run it.
#
# Reusable by any xDS interop suite (client side here, server side in the
# security work): start the control plane with a JSON scenario (see
# grpc-compio-xds/src/control_plane/scenario.rs for the format), write a
# bootstrap that points xDS clients and servers at it, and stop everything
# on exit.
#
#   . scripts/interop/xds/lib.sh
#   xds_control_plane_start scenario.json 19000     # sets XDS_CP_PID
#   xds_bootstrap "$dir/bootstrap.json" 19000       # GRPC_XDS_BOOTSTRAP file
#   xds_spawn name cmd...                           # background, logged, killed at exit
#   xds_wait_port 19001
#   xds_stop_all

# shellcheck source=../lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

XDS_INTEROP="${XDS_INTEROP:-${INTEROP_ROOT}/target/release/xds-interop}"
XDS_LOG_DIR="${XDS_LOG_DIR:-${INTEROP_CACHE}/logs/xds}"
mkdir -p "${XDS_LOG_DIR}"
XDS_PIDS=()

# Runs a command in the background with its output in $XDS_LOG_DIR/<name>.log.
xds_spawn() {
  local name="$1"; shift
  "$@" >"${XDS_LOG_DIR}/${name}.log" 2>&1 &
  XDS_PIDS+=("$!")
}

# Waits until something listens on 127.0.0.1:<port> (20 s at most).
xds_wait_port() {
  local port="$1" i
  for i in $(seq 1 200); do
    (exec 3<>"/dev/tcp/127.0.0.1/${port}") 2>/dev/null && return 0
    sleep 0.1
  done
  die "nothing listens on port ${port}"
}

# Starts the control plane on <port> serving <scenario.json>.
xds_control_plane_start() {
  local scenario="$1" port="$2"
  [[ -x "${XDS_INTEROP}" ]] || die "build ${XDS_INTEROP} first (scripts/interop/xds/build.sh)"
  xds_spawn "control-plane-${port}" "${XDS_INTEROP}" control-plane --port "${port}" --scenario "${scenario}"
  XDS_CP_PID="$!"
  xds_wait_port "${port}"
}

# Writes a bootstrap for the control plane on <port>. Servers use the
# listener template grpc/server?xds.resource.listening_address=%s.
xds_bootstrap() {
  local file="$1" port="$2" node="${3:-xds-interop}"
  cat >"${file}" <<JSON
{
  "xds_servers": [{
    "server_uri": "localhost:${port}",
    "channel_creds": [{"type": "insecure"}],
    "server_features": ["xds_v3"]
  }],
  "node": {"id": "${node}", "locality": {"zone": "interop"}},
  "server_listener_resource_name_template": "grpc/server?xds.resource.listening_address=%s"
}
JSON
}

# Writes `xds-interop certs` into <dir>: a CA and a certificate it signed
# (SANs spiffe://grpc-compio/interop and localhost).
xds_certs() {
  "${XDS_INTEROP}" certs --dir "$1" || die "cannot write certificates into $1"
}

# xds_bootstrap_certs <file> <port> <certs-dir>: xds_bootstrap's, plus a
# file_watcher certificate provider instance "certs" over <certs-dir> (from
# xds_certs), for listeners and clusters with TLS (gRFC A29).
xds_bootstrap_certs() {
  local file="$1" port="$2" dir="$3"
  xds_bootstrap "${file}.base" "${port}"
  sed '$d' "${file}.base" >"${file}"
  rm -f "${file}.base"
  cat >>"${file}" <<JSON
  ,"certificate_providers": {"certs": {"plugin_name": "file_watcher", "config": {
    "certificate_file": "${dir}/cert.pem",
    "private_key_file": "${dir}/key.pem",
    "ca_certificate_file": "${dir}/ca.pem",
    "refresh_interval": "600s"}}}
}
JSON
}

# Stops everything xds_spawn started.
xds_stop_all() {
  local pid
  for pid in "${XDS_PIDS[@]}"; do
    kill "${pid}" 2>/dev/null || true
  done
  for pid in "${XDS_PIDS[@]}"; do
    wait "${pid}" 2>/dev/null || true
  done
  XDS_PIDS=()
}
