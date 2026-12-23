#!/usr/bin/env bash
# Decides whether a CI pipeline's code jobs run, for the `changes` job of
# each pipeline (ci.yml, unit.yml, integration.yml): prints `code=true` or
# `code=false`, and appends it to $GITHUB_OUTPUT when that is set.
#
#   scripts/ci/changes.sh EVENT_NAME
#
# Pushes (main, release/*) and scheduled or manual runs always run
# everything. A pull request skips the code jobs when every file it changes
# is documentation: *.md, assets/, LICENSE. The checkout must be the pull
# request's merge commit with its first parent (fetch-depth 2).
set -euo pipefail

event=${1:?usage: scripts/ci/changes.sh EVENT_NAME}
code=true
if [ "$event" = pull_request ]; then
    # The merge commit's first parent is the base.
    changed=$(git diff --name-only HEAD^1 HEAD)
    echo "$changed"
    if ! echo "$changed" | grep -Ev '(\.md$|^assets/|^LICENSE$)' | grep -q .; then
        code=false
    fi
fi
echo "code=$code"
if [ -n "${GITHUB_OUTPUT:-}" ]; then
    echo "code=$code" >> "$GITHUB_OUTPUT"
fi
