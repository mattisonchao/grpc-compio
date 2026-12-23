#!/usr/bin/env bash
# Checks that README.md's platform table and CI agree:
# - its runners are the push runners of the Unit pipeline's `unit` job
#   (unit.yml) plus the macOS pipeline's runner (macos.yml), and
# - every push runner of the Integration pipeline's `sim` job
#   (integration.yml) is on a row that names the simulator.
#
#   scripts/dev/platforms.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
workflows=$root/.github/workflows
readme=$root/README.md

# The runners a job uses on pushes, one per line: the push branch of its
# `os:` matrix, `github.event_name == 'push' && '[...]' || '[...]'`, or else
# its plain `runs-on:` value.
#
#   runners FILE JOB
runners() {
    awk -v job="  $2:" '
        $0 == job { on = 1; next }
        on && /^  [a-z0-9-]+:$/ { exit }
        on && /^ +os:/ { print; exit }
        on && /^ +runs-on: [a-z]/ { print; exit }
    ' "$workflows/$1" | sed -n "
        s/.*'push' *&& *'\(\[[^]]*\]\)'.*/\1/p
        t
        s/^ *runs-on: *\([a-z0-9.-]*\) *$/\1/p
    " | tr -d '[]" ' | tr ',' '\n' | sed '/^$/d' | sort
}

# The rows of README.md's platform table as "runner<TAB>row".
rows() {
    awk '
        /^#+ Platforms$/ { on = 1; next }
        on && /^#/ { exit }
        on && /^\| / { print }
    ' "$readme" | sed -n 's/^| [^|]* | `\([^`]*\)` |\(.*\)/\1\t\2/p'
}

unit=$(runners unit.yml unit)
macos=$(runners macos.yml macos)
sim=$(runners integration.yml sim)
[ -n "$unit" ] || { echo "platforms: no push runners found in unit.yml's unit job" >&2; exit 1; }
[ -n "$macos" ] || { echo "platforms: no runner found in macos.yml's macos job" >&2; exit 1; }
[ -n "$sim" ] || { echo "platforms: no push runners found in integration.yml's sim job" >&2; exit 1; }
check=$(printf '%s\n%s\n' "$unit" "$macos" | sort -u)
table=$(rows | cut -f1 | sort)
[ -n "$table" ] || { echo "platforms: no platform table found in README.md" >&2; exit 1; }

status=0
if [ "$check" != "$table" ]; then
    echo "platforms: README.md's platform table and CI (unit.yml, macos.yml) name different runners:" >&2
    diff <(echo "$table") <(echo "$check") | sed -n 's/^</  README only:/p; s/^>/  CI only:/p' >&2
    status=1
fi
for runner in $sim; do
    if ! rows | awk -F'\t' -v r="$runner" '$1 == r && $2 ~ /simulator/ { found = 1 } END { exit !found }'; then
        echo "platforms: integration.yml's sim job runs on $runner, but README.md's row for it doesn't say so" >&2
        status=1
    fi
done
[ "$status" -ne 0 ] || echo "platforms: README.md matches CI ($(echo $check))"
exit "$status"
