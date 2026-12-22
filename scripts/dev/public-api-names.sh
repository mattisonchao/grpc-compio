#!/usr/bin/env bash
# Lists every public item of grpc-compio that the public API test
# (crates/grpc-compio/tests/api/public_api.rs and its public_api/ children)
# doesn't name, and exits 1 if there is any (#218). The test imports each
# public path, so a moved or removed item breaks the build; an item it doesn't
# name isn't protected.
#
# It reads the item list from the docs `just doc` builds (all.html of
# grpc-compio, all features), so build them first: `just public-api-names`
# does. No other build; plain bash, grep and sed, so it runs on Linux and macOS.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

all_html="${CARGO_TARGET_DIR:-target}/doc/grpc_compio/all.html"
tests=crates/grpc-compio/tests/api
if [ ! -f "$all_html" ]; then
  echo "public-api-names: $all_html is missing; build the docs first (just doc)"
  exit 1
fi

# all.html links each item as <module path>/<kind>.<Name>.html.
all=$(grep -o 'href="[^"]*"' "$all_html" | sed 's/href="//; s/"$//' | grep -Ev '^(\.\.|#|http)' \
  | sed -E 's#\.html$##; s#/#::#g; s#(^|::)(struct|enum|trait|fn|type|macro|constant|derive|attr|union|static|traitalias)\.([A-Za-z0-9_]+)$#\1\3#' \
  | LC_ALL=C sort -u)
named=$(cat "$tests/public_api.rs" "$tests"/public_api/*.rs | grep -o 'grpc_compio::[A-Za-z0-9_:]*' \
  | sed 's/^grpc_compio:://' | LC_ALL=C sort -u)

missing=$(LC_ALL=C comm -23 <(echo "$all") <(echo "$named"))
if [ -n "$missing" ]; then
  echo "$missing" | sed "s|^|public item not named in $tests/public_api.rs: |"
  echo "public-api-names: $(echo "$missing" | wc -l | tr -d ' ') public items are not named; add a \`use grpc_compio::<path> as _;\` for each"
  exit 1
fi
echo "public-api-names: every public item is named"
