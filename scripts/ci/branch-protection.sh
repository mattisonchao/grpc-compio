#!/usr/bin/env bash
# The repository rules that make every change land through a pull request
# (RELEASING.md, "Branch protection"), as GitHub rulesets:
#
# - "main and release branches" (the default branch and release/*): no
#   direct push, no force-push, no deletion; linear history; a pull request
#   with its review threads resolved; the required checks lint-result,
#   unit-result and integration-result (the CI pipelines' aggregates)
#   passing. No approval count, since the project has one maintainer, and
#   nobody bypasses the rules.
# - "release tags" (v*): only repository admins create them; nobody moves
#   or deletes one.
#
# Plus the repository settings the flow uses: rebase and squash merges (no
# merge commits), auto-merge, and head branches deleted after merging.
#
#   scripts/ci/branch-protection.sh           print what it would send
#   scripts/ci/branch-protection.sh --apply   create or update the rulesets and settings
#
# GH_REPO=owner/name picks the repository (default: the one origin points
# at). Needs gh logged in as a repository admin. Running it again updates
# the rulesets in place (found by name).
set -euo pipefail

apply=
if [ "${1:-}" = --apply ]; then
    apply=1
elif [ $# -ne 0 ]; then
    sed -n '2,24p' "$0" >&2
    exit 2
fi
repo=${GH_REPO:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}

# GitHub Actions' app id: the required checks must come from a workflow.
actions_app=15368
# The repository role "admin".
admin_role=5

branches=$(cat <<JSON
{
  "name": "main and release branches",
  "target": "branch",
  "enforcement": "active",
  "conditions": {
    "ref_name": { "include": ["~DEFAULT_BRANCH", "refs/heads/release/*"], "exclude": [] }
  },
  "bypass_actors": [],
  "rules": [
    { "type": "deletion" },
    { "type": "non_fast_forward" },
    { "type": "required_linear_history" },
    {
      "type": "pull_request",
      "parameters": {
        "required_approving_review_count": 0,
        "dismiss_stale_reviews_on_push": true,
        "require_code_owner_review": false,
        "require_last_push_approval": false,
        "required_review_thread_resolution": true,
        "allowed_merge_methods": ["rebase", "squash"]
      }
    },
    {
      "type": "required_status_checks",
      "parameters": {
        "strict_required_status_checks_policy": false,
        "do_not_enforce_on_create": false,
        "required_status_checks": [
          { "context": "lint-result", "integration_id": $actions_app },
          { "context": "unit-result", "integration_id": $actions_app },
          { "context": "integration-result", "integration_id": $actions_app }
        ]
      }
    }
  ]
}
JSON
)

tags=$(cat <<JSON
{
  "name": "release tags",
  "target": "tag",
  "enforcement": "active",
  "conditions": {
    "ref_name": { "include": ["refs/tags/v*"], "exclude": [] }
  },
  "bypass_actors": [
    { "actor_id": $admin_role, "actor_type": "RepositoryRole", "bypass_mode": "always" }
  ],
  "rules": [
    { "type": "creation" },
    { "type": "update" },
    { "type": "deletion" },
    { "type": "non_fast_forward" }
  ]
}
JSON
)

settings='{
  "allow_merge_commit": false,
  "allow_rebase_merge": true,
  "allow_squash_merge": true,
  "allow_auto_merge": true,
  "delete_branch_on_merge": true
}'

# put_ruleset JSON: creates the ruleset, or updates the one of that name.
put_ruleset() {
    local name id
    name=$(jq -r .name <<< "$1")
    id=$(gh api "repos/$repo/rulesets" --jq ".[] | select(.name == \"$name\") | .id")
    if [ -n "$id" ]; then
        gh api -X PUT "repos/$repo/rulesets/$id" --input - <<< "$1" > /dev/null
        echo "updated ruleset '$name' ($id)"
    else
        id=$(gh api -X POST "repos/$repo/rulesets" --input - <<< "$1" --jq .id)
        echo "created ruleset '$name' ($id)"
    fi
}

if [ -z "$apply" ]; then
    echo "# $repo: what --apply would send"
    echo "## PATCH repos/$repo"
    echo "$settings"
    echo "## ruleset"
    jq . <<< "$branches"
    echo "## ruleset"
    jq . <<< "$tags"
    exit 0
fi
gh api -X PATCH "repos/$repo" --input - <<< "$settings" > /dev/null
echo "updated the merge settings of $repo"
put_ruleset "$branches"
put_ruleset "$tags"
echo "done; check them at https://github.com/$repo/rules"
