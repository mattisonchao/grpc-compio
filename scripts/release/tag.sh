#!/usr/bin/env bash
# Tags a merged release pull request's commit, which starts the release
# workflow (release.yml: crates.io and the GitHub release).
#
#   scripts/release/tag.sh X.Y.Z           check, then print the commands
#   scripts/release/tag.sh --push X.Y.Z    check, tag and push the tag
#
# It finds the newest commit `release: version X.Y.Z ...` (or `X.Y.Z, ...`)
# on origin's main (X.Y.0)
# or release/X.Y (a patch), checks that its Cargo.toml says X.Y.Z, that
# v X.Y.Z is not tagged yet, and that every CI pipeline's push run on it
# passed (Lint, Unit, Integration, macOS: what release.yml checks again
# before it publishes). Needs gh, logged in.
set -euo pipefail

push=
if [ "${1:-}" = --push ]; then
    push=1
    shift
fi
version=${1:?usage: scripts/release/tag.sh [--push] X.Y.Z}
[[ $version =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]] || { echo "tag.sh: '$version' is not X.Y.Z" >&2; exit 2; }
if [ "${BASH_REMATCH[3]}" = 0 ]; then
    branch=main
else
    branch=release/${BASH_REMATCH[1]}.${BASH_REMATCH[2]}
fi
tag=v$version

git fetch -q --tags origin "$branch"
if git rev-parse -q --verify "refs/tags/$tag" > /dev/null; then
    echo "tag.sh: $tag already exists ($(git rev-parse --short "$tag^{commit}"))" >&2
    exit 1
fi
version_re=${version//./\\.}
sha=$(git log FETCH_HEAD -E --grep="^release: version $version_re([ ,]|$)" --format=%H -n 1)
if [ -z "$sha" ]; then
    echo "tag.sh: no commit 'release: version $version' on origin/$branch; is the release pull request merged?" >&2
    exit 1
fi
echo "release commit: $(git show -s --format='%h %s' "$sha")"
if ! git show "$sha:Cargo.toml" | grep -q "^version = \"$version_re\"$"; then
    echo "tag.sh: Cargo.toml at $sha does not say version $version" >&2
    exit 1
fi
if [ "$(git rev-parse FETCH_HEAD)" != "$sha" ]; then
    echo "note: origin/$branch has moved past the release commit; the tag goes on the release commit"
fi

# GH_REPO (owner/name) overrides the repository origin points at.
repo=${GH_REPO:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}
failed=0
for workflow in ci.yml unit.yml integration.yml macos.yml; do
    conclusion=$(gh run list --repo "$repo" --workflow "$workflow" --commit "$sha" --event push \
        --json conclusion,status --jq '[.[] | select(.status == "completed")][0].conclusion') \
        || conclusion="unknown (gh failed)"
    echo "$workflow: ${conclusion:-not finished}"
    [ "$conclusion" = success ] || failed=1
done
if [ "$failed" -ne 0 ]; then
    echo "tag.sh: CI has not passed on $sha yet; wait for it (or rerun a failed pipeline) and run this again" >&2
    exit 1
fi

if [ -z "$push" ]; then
    echo
    echo "Everything checks out. To release:"
    echo "  git tag -a $tag -m 'grpc-compio $version' $sha && git push origin $tag"
    echo "(or run: just release-tag $version --push)"
    exit 0
fi
git tag -a "$tag" -m "grpc-compio $version" "$sha"
git push origin "$tag"
echo "pushed $tag; the release workflow publishes it: gh run list --workflow release.yml -L 1"
