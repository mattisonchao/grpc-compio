#!/usr/bin/env bash
# Fails if a tracked file names a downstream project listed in
# scripts/dev/downstream-names (#150). CHANGELOG.md is exempt: it records
# history as it was.
#
#   scripts/dev/no-downstream-names.sh
set -euo pipefail

cd "$(dirname "$0")/../.."
list=scripts/dev/downstream-names
pattern=$(grep -v -e '^#' -e '^[[:space:]]*$' "$list" | paste -sd '|' -)
[ -n "$pattern" ] || { echo "no-downstream-names: $list lists no names" >&2; exit 1; }

if git grep -n -i -E "$pattern" -- ':!CHANGELOG.md' ":!$list" >&2; then
    echo "no-downstream-names: the lines above name a downstream project ($list)." >&2
    echo "grpc-compio stays independent of its users: describe the case generically." >&2
    exit 1
fi
echo "no-downstream-names: no downstream project is named"
