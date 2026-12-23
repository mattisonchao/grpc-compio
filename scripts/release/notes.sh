#!/usr/bin/env bash
# Drafts a release's CHANGELOG.md entry and GitHub release notes.
#
#   scripts/release/notes.sh <milestone> [since]  update CHANGELOG.md, print the notes
#   scripts/release/notes.sh --extract <version>  print a version's notes from CHANGELOG.md
#
# The draft comes from the milestone's closed issues (completed, not "not
# planned") and the commits since the previous release (`since`, by default
# the previous version's tag, or where its release branch left this one),
# grouped by label: breaking, bug, enhancement, documentation, testing,
# dependencies. A commit that says "Fixes #N" or "Refs #N" is listed under
# its issue; the other commits are grouped by the area their subject
# starts with.
#
# The milestone's title is the version (0.9.0). Its entry in CHANGELOG.md has
# hand-written Highlights and Upgrading sections, which are kept: only the
# lines between the GENERATED markers are rewritten. A line
#   <!-- override #N [Section]: text -->
# in the entry (outside the markers) replaces issue N's generated line: its
# section, its text, or both (`[Section]` and `: text` are each optional).
# A line `<!-- refs #N: sha sha ... -->` lists commits that landed without
# "Refs #N" under issue N.
#
# The commits end at the version's tag once it exists, so a past release can
# be drafted again. A patch release (x.y.Z) adds no API: its enhancements are
# listed as "Improved".
#
# GitHub: one GraphQL search per 100 issues, through gh. ISSUES_TSV=<file>
# reads "number<TAB>labels<TAB>title" lines from a file instead (no API call).
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
changelog=$root/CHANGELOG.md
begin='<!-- BEGIN GENERATED'
end='<!-- END GENERATED -->'

# The notes of one version: its CHANGELOG.md section without the heading or
# the markers.
extract() {
    awk -v v="$1" '
        /^## / { on = index($0, "## [" v "]") == 1; next }
        on && !/^<!-- ((BEGIN|END) GENERATED|override #|refs #)/ { print }
    ' "$changelog" | cat -s | sed -e '/./,$!d' | sed -e ':a' -e '/^\n*$/{$d;N;ba' -e '}'
}

usage() { echo "usage: $0 <milestone> [since] | --extract <version>" >&2; exit 2; }
[ $# -ge 1 ] || usage
if [ "$1" = --extract ]; then
    [ $# -eq 2 ] || usage
    [ -f "$changelog" ] || exit 1
    notes=$(extract "$2")
    [ -n "$notes" ] || { echo "no entry for $2 in CHANGELOG.md" >&2; exit 1; }
    printf '%s\n' "$notes"
    exit 0
fi

milestone=$1
version=${milestone#v}
cd "$root"
until=HEAD
if git rev-parse -q --verify "refs/tags/v$version" > /dev/null; then until=v$version; fi
# By default the commits start at the previous version's tag, or where its
# release branch left this one (release/0.8 is tagged off main): the merge
# base of that tag and the end.
prev=$(git tag -l 'v*' | sed 's/^v//' | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' \
    | { cat; echo "$version"; } | sort -V | awk -v v="$version" '$0 == v { print p; exit } { p = $0 }')
since=${2:-${prev:+$(git merge-base "v$prev" "$until")}}
from=${2:-${prev:+v$prev}}
range=${since:+$since..}$until
case "$version" in *.0) improved="Added and improved" ;; *) improved="Improved" ;; esac

# The milestone's closed issues as "number<TAB>labels<TAB>title".
issues=$(mktemp)
trap 'rm -f "$issues"' EXIT
if [ -n "${ISSUES_TSV:-}" ]; then
    cp "$ISSUES_TSV" "$issues"
else
    repo=${GITHUB_REPOSITORY:-$(git remote get-url origin | sed -E 's#(\.git)?$##; s#^.*github\.com[:/]##')}
    gh api graphql --paginate \
        -f q="repo:$repo is:issue is:closed milestone:\"$milestone\"" \
        -f query='query($q: String!, $endCursor: String) {
            search(query: $q, type: ISSUE, first: 100, after: $endCursor) {
                pageInfo { hasNextPage endCursor }
                nodes { ... on Issue { number title stateReason labels(first: 20) { nodes { name } } } }
            }
        }' \
        --jq '.data.search.nodes[] | select(.stateReason != "NOT_PLANNED")
              | [.number, ([.labels.nodes[].name] | join(",")), .title] | @tsv' \
        | sort -n > "$issues"
fi

# The commits in range as "sha<TAB>subject<TAB>issue numbers", oldest first.
commits=$(git log --reverse --no-merges --format='%h%x1f%s%x1f%B%x1e' "$range" | awk '
    BEGIN { RS = "\x1e"; FS = "\x1f" }
    NF >= 3 {
        sub(/^\n+/, "", $1)
        refs = ""; body = $3
        while (match(body, /(Fixes|Fixed|Closes|Closed|Resolves|Refs|Part of) #[0-9]+/)) {
            ref = substr(body, RSTART, RLENGTH); sub(/.*#/, "", ref)
            refs = refs " " ref
            body = substr(body, RSTART + RLENGTH)
        }
        printf "%s\t%s\t%s\n", $1, $2, refs
    }')

# Commits that landed without "Refs #N": a line
#   <!-- refs #N: sha sha ... -->
# in the version's entry lists them under issue N, as if they said so.
extra_refs=$( [ -f "$changelog" ] && awk -v v="$version" '
    /^## / { on = index($0, "## [" v "]") == 1; next }
    on && match($0, /^<!-- refs #[0-9]+:/) {
        line = $0; sub(/^<!-- refs #/, "", line); sub(/ *-->[[:space:]]*$/, "", line)
        n = line; sub(/:.*/, "", n); sub(/^[0-9]+: */, "", line)
        k = split(line, shas, " ")
        for (i = 1; i <= k; i++) printf "%s\t%s\n", shas[i], n
    }' "$changelog" || true)
if [ -n "$extra_refs" ]; then
    commits=$(printf '%s\n' "$commits" | EXTRA="$extra_refs" awk -F'\t' -v OFS='\t' '
        BEGIN { k = split(ENVIRON["EXTRA"], lines, "\n"); for (i = 1; i <= k; i++) { split(lines[i], p, "\t"); sha[i] = p[1]; num[i] = p[2] } }
        {
            for (i = 1; i <= k; i++) {
                a = $1; b = sha[i]
                if (length(b) < length(a)) { a = substr(a, 1, length(b)) } else { b = substr(b, 1, length(a)) }
                if (a == b) $3 = $3 " " num[i]
            }
            print
        }')
fi

# The section of a set of labels, the first that matches.
section_of() {
    case ",$1," in
        *,breaking,*) echo "Breaking changes" ;;
        *,bug,*) echo "Fixed" ;;
        *,enhancement,*) echo "$improved" ;;
        *,documentation,*) echo "Documentation" ;;
        *,testing,*) echo "Testing" ;;
        *,dependencies,*) echo "Dependencies" ;;
        *) echo "Other" ;;
    esac
}
# The section of a commit no issue covers, from the area its subject names.
section_of_commit() {
    case "$1" in
        *'!:'* | *BREAKING*) echo "Breaking changes" ;;
        fix:* | fix\(*) echo "Fixed" ;;
        docs:* | skills:* | readme:*) echo "Documentation" ;;
        tests:* | tests,* | test:*) echo "Testing" ;;
        deps:* | build\(deps\)* | chore\(deps\)*) echo "Dependencies" ;;
        *) echo "Other" ;;
    esac
}

# The overrides of the version's entry as "number<TAB>section<TAB>text".
overrides=$( [ -f "$changelog" ] && awk -v v="$version" '
    /^## / { on = index($0, "## [" v "]") == 1; next }
    on && match($0, /^<!-- override #[0-9]+/) {
        line = $0; sub(/^<!-- override #/, "", line); sub(/ *-->[[:space:]]*$/, "", line)
        n = line; sub(/[^0-9].*/, "", n); line = substr(line, length(n) + 1)
        s = ""; if (match(line, /^ *\[[^]]*\]/)) { s = substr(line, RSTART, RLENGTH); sub(/^ *\[/, "", s); sub(/\]$/, "", s); line = substr(line, RSTART + RLENGTH) }
        t = ""; if (sub(/^ *: */, "", line)) t = line
        printf "%s\t%s\t%s\n", n, s, t
    }' "$changelog" || true)

entries=$(
    # Not `IFS=$'\t' read number labels title`: a tab is whitespace to
    # read, so an issue with no labels would shift its title into labels.
    while IFS= read -r line; do
        number=${line%%$'\t'*}; rest=${line#*$'\t'}
        labels=${rest%%$'\t'*}; title=${rest#*$'\t'}
        [ -n "$number" ] || continue
        override=$(printf '%s\n' "$overrides" | awk -F'\t' -v n="$number" '$1 == n' | tail -n 1)
        section=$(section_of "$labels")
        # An unlabeled issue: the area its first commit names.
        if [ -z "$labels" ]; then
            first=$(printf '%s\n' "$commits" | awk -F'\t' -v n="$number" '
                { split($3, r, " "); for (i in r) if (r[i] == n) { print $2; exit } }')
            [ -z "$first" ] || section=$(section_of_commit "$first")
        fi
        if [ -n "$override" ]; then
            o_section=$(printf '%s' "$override" | cut -f2); o_text=$(printf '%s' "$override" | cut -f3)
            section=${o_section:-$section}; title=${o_text:-$title}
        fi
        shas=$(printf '%s\n' "$commits" | awk -F'\t' -v n="$number" '
            { split($3, r, " "); for (i in r) if (r[i] == n) { printf "%s%s", sep, $1; sep = ", " } }')
        printf '%s\t- %s (#%s%s)\n' "$section" "$title" "$number" "${shas:+; $shas}"
    done < "$issues"
    printf '%s\n' "$commits" | while IFS=$'\t' read -r sha subject refs; do
        [ -n "$sha" ] || continue
        case "$subject" in release:*) continue ;; esac
        covered=
        for ref in $refs; do
            if cut -f1 "$issues" | grep -qx "$ref"; then covered=1; fi
        done
        [ -z "$covered" ] || continue
        printf '%s\t- %s (%s)\n' "$(section_of_commit "$subject")" "$subject" "$sha"
    done
)

known="Breaking changes|Fixed|$improved|Documentation|Testing|Dependencies|Other"
printf '%s\n' "$entries" | cut -f1 | sort -u | while read -r s; do
    [ -z "$s" ] || printf '%s\n' "$known" | tr '|' '\n' | grep -qxF "$s" \
        || echo "warning: unknown section \"$s\" (an override?); its lines are left out" >&2
done

generated=$(
    echo "$begin by scripts/release/notes.sh $milestone; edits between the markers are overwritten -->"
    for section in "Breaking changes" "Fixed" "$improved" "Documentation" "Testing" "Dependencies" "Other"; do
        lines=$(printf '%s\n' "$entries" | awk -F'\t' -v s="$section" '$1 == s { print $2 }')
        [ -n "$lines" ] || continue
        printf '\n### %s\n\n%s\n' "$section" "$lines"
    done
    echo
    echo "$end"
)

date=Unreleased
if git rev-parse -q --verify "refs/tags/v$version" > /dev/null; then
    date=$(git log -1 --format=%cs "v$version")
fi

[ -f "$changelog" ] || printf '# Changelog\n\nThe notable changes of each release. Each entry is drafted by `just release-notes <milestone>`; its Highlights and Upgrading sections are written by hand.\n' > "$changelog"

new=$(mktemp)
trap 'rm -f "$issues" "$new"' EXIT
if grep -q "^## \[$version\]" "$changelog"; then
    # Replace the generated lines of the version's entry, or add them at its end.
    GENERATED="$generated" awk -v v="$version" -v b="$begin" -v e="$end" '
        function flush() { if (on && !done) { print ENVIRON["GENERATED"]; print ""; done = 1 } }
        /^## / { flush(); on = index($0, "## [" v "]") == 1 }
        on && index($0, b) == 1 { skip = 1 }
        skip { if (index($0, e) == 1) { skip = 0; print ENVIRON["GENERATED"]; done = 1 } ; next }
        { print }
        END { flush() }
    ' "$changelog" > "$new"
else
    # A new entry above the newest one.
    entry=$(printf '## [%s] - %s\n\n### Highlights\n\n<!-- Hand-written: what this release is about. -->\n\n### Upgrading\n\n<!-- Hand-written: what users change, with before and after. -->\n\n%s\n' \
        "$version" "$date" "$generated")
    ENTRY="$entry" awk '
        /^## / && !done { print ENVIRON["ENTRY"]; print ""; done = 1 }
        { print }
        END { if (!done) { print ""; print ENVIRON["ENTRY"] } }
    ' "$changelog" > "$new"
fi
# The date once the tag exists.
sed -i.bak "s/^## \[$version\] - Unreleased$/## [$version] - $date/" "$new" && rm -f "$new.bak"
cat -s "$new" > "$changelog"

echo "CHANGELOG.md: the $version entry is updated (from ${from:-the first commit}, $(wc -l < "$issues" | tr -d ' ') issues)" >&2
extract "$version"
