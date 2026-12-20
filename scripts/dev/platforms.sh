#!/usr/bin/env bash
# Checks that README.md's platform table and CI agree:
# - its runners are the push runners of ci.yml's `check` job, and
# - every push runner of the `sim` job is on a row that names the simulator.
#
#   scripts/dev/platforms.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
ci=$root/.github/workflows/ci.yml
readme=$root/README.md

# The runners a job of ci.yml uses on pushes, one per line: the push branch of
# its `os:` matrix, `github.event_name == 'push' && '[...]' || '[...]'`.
runners() {
    awk -v job="  $1:" '
        $0 == job { on = 1; next }
        on && /^  [a-z-]+:$/ { exit }
        on && /^ +os:/ { print; exit }
    ' "$ci" | sed -n "s/.*'push' *&& *'\(\[[^]]*\]\)'.*/\1/p" | tr -d '[]" ' | tr ',' '\n' | sed '/^$/d' | sort
}

# The rows of README.md's platform table as "runner<TAB>row".
rows() {
    awk '
        /^#+ Platforms$/ { on = 1; next }
        on && /^#/ { exit }
        on && /^\| / { print }
    ' "$readme" | sed -n 's/^| [^|]* | `\([^`]*\)` |\(.*\)/\1\t\2/p'
}

check=$(runners check)
sim=$(runners sim)
table=$(rows | cut -f1 | sort)
[ -n "$check" ] || { echo "platforms: no push runners found in ci.yml's check job" >&2; exit 1; }
[ -n "$sim" ] || { echo "platforms: no push runners found in ci.yml's sim job" >&2; exit 1; }
[ -n "$table" ] || { echo "platforms: no platform table found in README.md" >&2; exit 1; }

status=0
if [ "$check" != "$table" ]; then
    echo "platforms: README.md's platform table and ci.yml's check job name different runners:" >&2
    diff <(echo "$table") <(echo "$check") | sed -n 's/^</  README only:/p; s/^>/  ci.yml only:/p' >&2
    status=1
fi
for runner in $sim; do
    if ! rows | awk -F'\t' -v r="$runner" '$1 == r && $2 ~ /simulator/ { found = 1 } END { exit !found }'; then
        echo "platforms: ci.yml's sim job runs on $runner, but README.md's row for it doesn't say so" >&2
        status=1
    fi
done
[ "$status" -ne 0 ] || echo "platforms: README.md matches CI ($(echo $check))"
exit "$status"
