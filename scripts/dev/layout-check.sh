#!/usr/bin/env bash
# Finds what a branch rebased onto the 0.1.1 layout still has in the old
# layout. Prints one line per problem and exits 1 if there is any.
# See scripts/dev/rebase-onto-layout.md.
#
#   scripts/dev/layout-check.sh          # the checks below
#   scripts/dev/layout-check.sh --api    # also: public items the path test doesn't name (builds docs)
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
problems=0
say() { echo "$*"; problems=$((problems + 1)); }

# 1. Files left at the old crate paths, or new crates at the root (directory
#    renames miss new directories).
for crate in grpc-compio grpc-compio-*/; do
  crate=${crate%/}
  if [ -e "$crate" ]; then
    git ls-files "$crate" | sed "s|^|old path, move under crates/: |" | while read -r l; do echo "$l"; done
    [ -n "$(git ls-files "$crate")" ] && problems=$((problems + 1))
  fi
done

# 2. Test files that aren't a module of an area binary.
tests=crates/grpc-compio/tests
for f in "$tests"/*.rs; do
  case "$(basename "$f")" in tracing.rs | send_backpressure.rs) ;; *) say "test file at the top of tests/, make it a module of an area binary: $f" ;; esac
done
for dir in api client server transport end2end_cpp; do
  for f in "$tests/$dir"/*.rs; do
    name=$(basename "$f" .rs)
    [ "$name" = main ] && continue
    grep -qE "^mod $name;" "$tests/$dir/main.rs" || say "not declared in $dir/main.rs (and may belong to another area): $f"
  done
done
if git grep -nE '^(mod common|mod certs);' -- "$tests"/*/ | grep -v '/main.rs:' >/dev/null; then
  git grep -nE '^(mod common|mod certs);' -- "$tests"/*/ | grep -v '/main.rs:' | sed 's/^/replace with `use crate::common;` (or certs): /'
  problems=$((problems + 1))
fi

# 3. Server internals named at their old transport/ paths, or new files there.
git grep -nE 'crate::transport::(server|driver|listener|stream|shutdown|conn|owner|http2|unix|per_core|commands)\b|crate::routing::redirect|transport/(server|driver|listener|stream|shutdown|conn|owner|http2|unix|per_core|commands)' -- crates skills \
  | sed 's/^/old module path (now crate::server::...): /' | grep . && problems=$((problems + 1))
for f in $(git ls-files crates/grpc-compio/src/transport); do
  case "$f" in */transport/mod.rs | */transport/error.rs | */transport/http3.rs | */transport/in_process.rs | */transport/io.rs | */transport/tls.rs | */transport/tls/* | */transport/bdp.rs | */transport/tcp.rs \
    | */transport/custom.rs | */transport/header_limits.rs | */transport/header_limits/* \
    | */transport/peer_settings.rs | */transport/peer_settings/*) ;; # shared by client and server
    *) say "new file under transport/ (server-only code belongs in server/): $f" ;; esac
done

# 4. Dependencies declared in a member instead of [workspace.dependencies].
for f in $(git ls-files '*Cargo.toml' | grep -v '^Cargo.toml$' | grep -v '^interop/rust/'); do
  awk -v f="$f" '/^\[/{sec=$0} sec ~ /dependencies/ && /^[A-Za-z0-9_-]+ *=/ && !/workspace *= *true/ {print "dependency not inherited, move it to [workspace.dependencies]: " f ": " $0; bad=1} END{exit bad}' "$f" || problems=$((problems + 1))
done

# 5. Public items the path test doesn't name (optional: builds the docs).
if [ "${1:-}" = --api ]; then
  cargo doc -p grpc-compio --no-deps --all-features -q
  all=$(grep -o 'href="[^"]*"' target/doc/grpc_compio/all.html | sed 's/href="//; s/"$//' | grep -v '^\.\.\|^#\|^http' \
    | sed -E 's#\.html$##; s#/#::#g; s#(^|::)(struct|enum|trait|fn|type|macro|constant|derive|attr|union|static|traitalias)\.([A-Za-z0-9_]+)$#\1\3#' | sort)
  named=$(grep -o 'grpc_compio::[A-Za-z0-9_:]*' "$tests/api/public_api.rs" | sed 's/^grpc_compio:://' | sort)
  comm -23 <(echo "$all") <(echo "$named") | sed 's|^|public item not named in tests/api/public_api.rs: |' | grep . && problems=$((problems + 1))
fi

if [ "$problems" -gt 0 ]; then exit 1; fi
echo "layout-check: nothing left in the old layout"
