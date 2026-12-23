#!/usr/bin/env bash
# Fails when a commit in BASE..HEAD has no `Signed-off-by:` line: every
# commit is signed off (`git commit -s`), certifying the Developer
# Certificate of Origin (CONTRIBUTING.md, "Commits").
#
#   scripts/ci/signoff.sh BASE HEAD
set -euo pipefail

base=${1:?usage: scripts/ci/signoff.sh BASE HEAD}
head=${2:?usage: scripts/ci/signoff.sh BASE HEAD}
missing=0
for commit in $(git rev-list "$base..$head"); do
    if ! git show -s --format=%B "$commit" | grep -q '^Signed-off-by: '; then
        echo "not signed off: $(git show -s --format='%h %s' "$commit")" >&2
        missing=$((missing + 1))
    fi
done
if [ "$missing" -ne 0 ]; then
    echo "$missing commit(s) without Signed-off-by; amend them with \`git commit --amend -s\` (or \`git rebase --signoff $base\`) and push again" >&2
    exit 1
fi
echo "every commit in $base..$head is signed off"
