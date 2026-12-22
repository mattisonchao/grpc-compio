#!/usr/bin/env bash
# Checks the repository's layout. Prints one line per problem and exits 1 if
# there is any. `just layout-check` runs it, and so do `just check` and CI.
# It started as the check for rebasing a branch onto the 0.1.1 layout
# (scripts/dev/rebase-onto-layout.md); what's left are the rules that still
# hold for every change.
#
#   scripts/dev/layout-check.sh          # the checks below (no build)
#   scripts/dev/layout-check.sh --api    # also: public items the path test doesn't name (builds docs)
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
problems=0
say() { echo "$*"; problems=$((problems + 1)); }

# 1. Crates live under crates/: nothing at the old grpc-compio*/ paths at
#    the root.
for crate in grpc-compio grpc-compio-*/; do
  crate=${crate%/}
  if [ -e "$crate" ]; then
    git ls-files "$crate" | sed "s|^|old path, move under crates/: |" | while read -r l; do echo "$l"; done
    [ -n "$(git ls-files "$crate")" ] && problems=$((problems + 1))
  fi
done

# 2. grpc-compio's integration tests are one binary per area (fewer binaries
#    build and link faster). A test that sets process-wide state is a binary
#    of its own at the top of tests/, and is listed here with that state.
tests=crates/grpc-compio/tests
for f in "$tests"/*.rs; do
  case "$(basename "$f")" in
    tracing.rs) ;;            # the global tracing subscriber
    send_backpressure.rs) ;;  # a counting global allocator
    edge_paths.rs) ;;         # a process-wide subscriber taking every level
    metrics_registry.rs) ;;   # gRFC A79's process-wide metric registries
    wrr_custom_metrics.rs) ;; # an experiment environment variable
    *) say "test file at the top of tests/, make it a module of an area binary: $f" ;;
  esac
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

# 3. Every dependency is declared once, in the root [workspace.dependencies],
#    and members inherit it. A package with a [workspace] of its own (fuzz/,
#    which needs nightly and libFuzzer) can't inherit and is skipped.
for f in $(git ls-files '*Cargo.toml' | grep -v '^Cargo.toml$'); do
  grep -q '^\[workspace\]' "$f" && continue
  awk -v f="$f" '/^\[/{sec=$0} sec ~ /dependencies/ && /^[A-Za-z0-9_-]+ *=/ && !/workspace *= *true/ {print "dependency not inherited, move it to [workspace.dependencies]: " f ": " $0; bad=1} END{exit bad}' "$f" || problems=$((problems + 1))
done

# 4. Public items the path test doesn't name (optional: builds the docs).
#    `just public-api-names` runs the same check on the docs `just doc` built.
if [ "${1:-}" = --api ]; then
  cargo doc -p grpc-compio --no-deps --all-features -q
  scripts/dev/public-api-names.sh || problems=$((problems + 1))
fi

if [ "$problems" -gt 0 ]; then exit 1; fi
echo "layout-check: the layout is as expected"
