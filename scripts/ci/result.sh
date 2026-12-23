#!/usr/bin/env bash
# The aggregate check of a CI pipeline (lint-result, unit-result,
# integration-result): passes when every job it needs passed or was skipped
# on purpose, fails on a failed or cancelled one.
#
#   RESULTS="success skipped ..." scripts/ci/result.sh
#
# RESULTS is the needs' results, `join(needs.*.result, ' ')`.
set -euo pipefail

results=${RESULTS:?RESULTS: the jobs results, space-separated}
echo "job results: $results"
for result in $results; do
    case "$result" in
        success|skipped) ;;
        *) echo "a job ended '$result'" >&2; exit 1 ;;
    esac
done
