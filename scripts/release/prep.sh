#!/usr/bin/env bash
# Makes the release commit of version X.Y.Z, for a release pull request
# (RELEASING.md):
# - every crate's version is X.Y.Z (version.sh; a minor release's is
#   already, since main moves to the next minor right after a release);
# - CHANGELOG.md's X.Y.Z entry is drafted from the milestone (notes.sh) and
#   dated today; its hand-written Highlights and Upgrading stay as they are;
# - a minor release (X.Y.0) also moves SECURITY.md's supported-versions
#   table to X.Y, and the dependency snippets in README.md and skills/ to
#   "X.Y".
# Then it commits all that as `release: version X.Y.Z ...`, signed off, on a
# new branch release-prep/X.Y.Z (or, with --here, on the current branch).
# It pushes nothing.
#
#   scripts/release/prep.sh [--here] X.Y.Z [since]
#
#   --here     commit on the current branch instead of a new one
#   since      passed to notes.sh: where the release's commits start
#
# Run it from a clean checkout of the branch the release ships from: main
# for X.Y.0, release/X.Y for a patch. NOTES=skip leaves CHANGELOG.md's
# entry as it is (only the date is set), for an entry written by hand.
set -euo pipefail

here=
if [ "${1:-}" = --here ]; then
    here=1
    shift
fi
version=${1:?usage: scripts/release/prep.sh [--here] X.Y.Z [since]}
since=${2:-}
[[ $version =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]] || { echo "prep.sh: '$version' is not X.Y.Z" >&2; exit 2; }
major=${BASH_REMATCH[1]}
minor=${BASH_REMATCH[2]}
patch=${BASH_REMATCH[3]}
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

if [ "$patch" = 0 ]; then
    from=main
else
    from=release/$major.$minor
fi
branch=$(git rev-parse --abbrev-ref HEAD)
if [ -z "$here" ] && [ "$branch" != "$from" ]; then
    echo "prep.sh: $version ships from $from, but this checkout is on $branch" >&2
    exit 1
fi
if [ -n "$(git status --porcelain)" ]; then
    echo "prep.sh: the checkout has uncommitted changes; commit or stash them first" >&2
    exit 1
fi
if git rev-parse -q --verify "refs/tags/v$version" > /dev/null; then
    echo "prep.sh: v$version is already tagged" >&2
    exit 1
fi

# The version.
scripts/release/version.sh "$version"

# The CHANGELOG entry, dated today (UTC).
if [ "${NOTES:-}" != skip ]; then
    # shellcheck disable=SC2086 # since is one optional word
    scripts/release/notes.sh "$version" $since > /dev/null
fi
date=$(date -u +%F)
if ! grep -q "^## \[$version\] - " CHANGELOG.md; then
    echo "prep.sh: CHANGELOG.md has no $version entry; run notes.sh or write it" >&2
    exit 1
fi
sed -i.bak "s/^## \[$version\] - .*$/## [$version] - $date/" CHANGELOG.md
rm -f CHANGELOG.md.bak

# A new minor line: SECURITY.md's table and the dependency snippets.
if [ "$patch" = 0 ]; then
    if [ "$major" != 0 ]; then
        echo "prep.sh: from 1.0 on, SECURITY.md's window changes (STABILITY.md); update its table and the snippets by hand" >&2
    elif [ "$minor" -ge 1 ]; then
        cur=0.$minor
        prev=0.$((minor - 1))
        next=0.$((minor + 1)).0
        rows=$(printf '| %s.x | yes | yes |\n| %s.x | yes, until %s ships | no |\n| older | no; upgrade to %s | no |' \
            "$cur" "$prev" "$next" "$cur")
        # Replace the table's rows (the lines after `|---|---|---|`).
        awk -v rows="$rows" '
            /^\| Version \| Security fixes \| Bug fixes \|$/ { print; intable = 1; next }
            intable && /^\|---/ { print; print rows; skip = 1; next }
            skip && /^\|/ { next }
            { skip = 0; intable = 0; print }
        ' SECURITY.md > SECURITY.md.new
        mv SECURITY.md.new SECURITY.md
        sed -i.bak -E "s/\(for example 0\.[0-9]+\.3 and 0\.[0-9]+\.6\)/(for example $cur.3 and $prev.6)/" SECURITY.md
        rm -f SECURITY.md.bak
        grep -q "^| $cur.x | yes | yes |$" SECURITY.md \
            || { echo "prep.sh: SECURITY.md's table was not updated; do it by hand" >&2; exit 1; }

        # "0.12" -> "0.13" in the lines that name a grpc-compio crate.
        prev_re=${prev//./\\.}
        files=$(git ls-files README.md 'skills/*.md' 'skills/**/*.md' | sort -u)
        # shellcheck disable=SC2086 # file names have no spaces
        sed -i.bak -E "/grpc-compio/ s/\"$prev_re\"/\"$cur\"/g" $files
        for file in $files; do rm -f "$file.bak"; done
    fi
fi

git add -A
if [ -z "$here" ]; then
    git switch -c "release-prep/$version"
fi
git commit -q -s -F - <<MSG
release: version $version and its CHANGELOG entry, dated $date

Made by \`just release-prep $version\` (scripts/release/prep.sh): the
version, the CHANGELOG entry, and for a new minor line SECURITY.md's
supported-versions table and the dependency snippets.
MSG
git --no-pager show --stat --format='%h %s' HEAD
cat <<NEXT

Next (RELEASING.md):
  1. Check the CHANGELOG entry: Highlights, Upgrading, the generated lines.
  2. just release-check
  3. git push -u origin HEAD
     gh pr create --base $from --title "release: $version" --body "The $version release (RELEASING.md)."
  4. Once it is merged and CI passed on $from: just release-tag $version
NEXT
