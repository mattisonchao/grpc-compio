#!/usr/bin/env bash
# Prints the cargo flag that turns on every feature of the workspace's crates
# but those that build only against the patched OpenTelemetry SDK: what the
# recipes pass where they would pass --all-features. Those features are built
# and tested in tests/otel-histograms, which patches the SDK for itself.
#
#   scripts/dev/features.sh                    every workspace crate
#   scripts/dev/features.sh grpc-compio-otel   only the crates named
#   scripts/dev/features.sh --exclude benches  every crate but those named
#   scripts/dev/features.sh --patched-crates   the crates with such features
#
# Prints nothing when there is no feature to turn on.
set -euo pipefail

# Features that need the SDK with `MetricProducer` (opentelemetry-rust#3802,
# not yet released): `crate/feature`, one per entry.
patched_sdk=(grpc-compio-otel/prometheus-histograms)

if [ "${1:-}" = --patched-crates ]; then
    printf '%s\n' "${patched_sdk[@]%%/*}" | sort -u
    exit
fi

mode=include
names=()
for arg in "$@"; do
    case "$arg" in
        --exclude) mode=exclude ;;
        *) names+=("$arg") ;;
    esac
done

cargo metadata --format-version 1 --no-deps \
    | jq -r --arg mode "$mode" \
        --argjson names "$(printf '%s\n' "${names[@]}" | jq -R . | jq -s 'map(select(. != ""))')" \
        --argjson skip "$(printf '%s\n' "${patched_sdk[@]}" | jq -R . | jq -s .)" '
        [ .packages[]
          | .name as $crate
          | select(($names | length) == 0
                   or (($names | index($crate)) != null) == ($mode == "include"))
          | .features | keys[]
          | "\($crate)/\(.)"
          | . as $feature
          | select(($skip | index($feature)) == null) ]
        | if length == 0 then "" else "--features " + join(",") end'
