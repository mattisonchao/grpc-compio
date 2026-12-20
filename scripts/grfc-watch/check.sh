#!/usr/bin/env bash
# Compares the gRFCs (github.com/grpc/proposal) and the latest releases of
# gRPC C++, grpc-go, grpc-java and tonic with the baseline the compatibility
# table was last checked against (scripts/grfc-watch/baseline.txt).
#
#   scripts/grfc-watch/check.sh          print what changed, as Markdown
#                                        (nothing when nothing changed)
#   scripts/grfc-watch/check.sh update   rewrite the baseline to the
#                                        current state; commit it with the
#                                        matching compatibility.md update
#
# Uses only `git ls-remote`, a blobless clone of grpc/proposal and the
# crates.io sparse index, so it needs no GitHub API token.
set -euo pipefail
export LC_ALL=C

here="$(cd "$(dirname "$0")" && pwd)"
baseline="$here/baseline.txt"
mode="${1:-check}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

proposal_url=https://github.com/grpc/proposal

# The current state, in the baseline's format:
#   head <proposal commit>
#   grfc <id> <file> <blob sha>
#   release <name> <version>
current() {
    git clone -q --depth 1 --filter=blob:none --no-checkout "$proposal_url" "$work/proposal"
    echo "head $(git -C "$work/proposal" rev-parse --short HEAD)"
    git -C "$work/proposal" ls-tree HEAD |
        awk '$2 == "blob" && $4 ~ /^[AGLP][0-9]+-/ { split($4, p, "-"); print "grfc", p[1], $4, $3 }' |
        sort -k2,2V
    local repo
    for repo in grpc/grpc grpc/grpc-go grpc/grpc-java; do
        printf 'release %s %s\n' "$repo" "$(git ls-remote --tags --refs "https://github.com/$repo.git" 'v*' |
            sed 's#.*refs/tags/##' | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | tail -1)"
    done
    # tonic no longer tags every release; crates.io has them all.
    printf 'release hyperium/tonic v%s\n' "$(curl -fsS https://index.crates.io/to/ni/tonic |
        grep -o '"vers":"[^"]*"' | cut -d'"' -f4 | grep -v -e '-' | sort -V | tail -1)"
}

current > "$work/now.txt"

if [[ "$mode" == update ]]; then
    {
        echo "# The state of grpc/proposal and of the peers' releases that"
        echo "# skills/reference/compatibility.md was last checked against."
        echo "# Regenerate with scripts/grfc-watch/check.sh update."
        cat "$work/now.txt"
    } > "$baseline"
    echo "baseline updated: $(head -1 "$work/now.txt")"
    exit 0
fi

grep -v '^#' "$baseline" > "$work/old.txt"
old_head="$(awk '$1 == "head" { print $2 }' "$work/old.txt")"
new_head="$(awk '$1 == "head" { print $2 }' "$work/now.txt")"

# id -> "file blob" per side.
awk '$1 == "grfc" { print $2, $3, $4 }' "$work/old.txt" | sort > "$work/old.grfc"
awk '$1 == "grfc" { print $2, $3, $4 }' "$work/now.txt" | sort > "$work/new.grfc"

link() { echo "[$1]($proposal_url/blob/master/$2)"; }

{
    added="$(join -v2 "$work/old.grfc" "$work/new.grfc" || true)"
    removed="$(join -v1 "$work/old.grfc" "$work/new.grfc" || true)"
    changed="$(join "$work/old.grfc" "$work/new.grfc" | awk '$3 != $5 || $2 != $4' || true)"
    if [[ -n "$added$removed$changed" ]]; then
        echo "### gRFCs ($old_head → $new_head)"
        echo
        while read -r id file _; do
            [[ -n "$id" ]] && echo "- New: $(link "$id" "$file")"
        done <<< "$added"
        while read -r id ofile _ nfile _; do
            [[ -n "$id" ]] && echo "- Changed: $(link "$id" "$nfile") ([diff]($proposal_url/compare/$old_head...$new_head))"
        done <<< "$changed"
        while read -r id file _; do
            [[ -n "$id" ]] && echo "- Removed: $id ($file)"
        done <<< "$removed"
        echo
    fi

    releases="$(join -j1 \
        <(awk '$1 == "release" { print $2, $3 }' "$work/old.txt" | sort) \
        <(awk '$1 == "release" { print $2, $3 }' "$work/now.txt" | sort) |
        awk '$2 != $3')"
    if [[ -n "$releases" ]]; then
        echo "### New releases"
        echo
        while read -r repo old new; do
            if [[ "$repo" == hyperium/tonic ]]; then
                notes="https://github.com/hyperium/tonic/releases"
            else
                notes="https://github.com/$repo/releases/tag/$new"
            fi
            echo "- $repo: $old → [$new]($notes)"
        done <<< "$releases"
        echo
    fi
} > "$work/report.md"

cat "$work/report.md"
