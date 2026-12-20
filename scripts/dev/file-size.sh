#!/usr/bin/env bash
# The file-size budget (issue #29, style/api.md "File size"): every tracked
# Rust file stays within 500 lines, or 800 for a test file (one under a
# `tests/` directory or named `tests.rs`), and no file holds an inline
# `#[cfg(test)] mod name { .. }` (tests go in their own file:
# `#[cfg(test)] mod tests;`). `just module-files` checks the other half of
# the rule: lib.rs and mod.rs hold declarations only.
#
# Files over budget today are listed in scripts/dev/file-size-allowlist.txt
# with their current size as a ceiling. The list only shrinks:
# - a listed file may not grow past its ceiling;
# - an entry whose file is back within budget (or gone) must be removed;
# - with a base revision, the list may not gain an entry or raise a ceiling
#   compared with the base's list (CI passes the pull request's base).
#
#   scripts/dev/file-size.sh                 # check the tree
#   scripts/dev/file-size.sh origin/main     # also check the list against a base
#   scripts/dev/file-size.sh --update        # rewrite the list's ceilings to
#                                            # the current sizes (only lowers them)
#
# No build needed: plain bash and POSIX awk, so it runs on Linux and macOS.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

code_limit=500
test_limit=800
list=scripts/dev/file-size-allowlist.txt

update=
base=
case "${1:-}" in
  --update) update=1 ;;
  "") ;;
  *) base=$1 ;;
esac

# Prints "<path> <lines> <limit> <inline-test-module line or 0>" per file.
measure() {
  git ls-files -z -- '*.rs' | xargs -0 env LC_ALL=C awk -v code="$code_limit" -v test="$test_limit" '
    function report() {
      if (file == "") return
      t = (file ~ /(^|\/)tests\// || file ~ /(^|\/)tests\.rs$/) ? test : code
      print file, lines, t, inline
    }
    FNR == 1 { report(); file = FILENAME; lines = 0; inline = 0; cfgtest = 0 }
    { lines++ }
    # An attribute line: remember whether a cfg(test) is in this item'"'"'s attributes.
    /^[ \t]*#\[/ { if ($0 ~ /cfg\((.*[^a-z_])?test([^a-z_].*)?\)/) cfgtest = 1; next }
    /^[ \t]*(\/\/.*)?$/ { next }
    {
      if (cfgtest && inline == 0 && $0 ~ /^[ \t]*(pub(\([^)]*\))?[ \t]+)?mod[ \t]+[A-Za-z_0-9]+[ \t]*\{/) inline = FNR
      cfgtest = 0
    }
    END { report() }
  '
}

measured=$(measure | sort)
listed=$(grep -Ev '^[[:space:]]*(#|$)' "$list" || true)

# One pass over the list (first input) and the files (second input).
# mode "check" prints a problem per line; mode "update" prints the new list.
compare() {
  LC_ALL=C awk -v list="$list" -v mode="$1" '
    FNR == NR {
      if (NF == 0) next
      if ($1 == "lines" && NF == 3 && $2 ~ /^[0-9]+$/) ceil[$3] = $2
      else if ($1 == "inline-tests" && NF == 3) inl[$3] = 1
      else { print list ": malformed entry \"" $0 "\""; next }
      order[++n] = $3 " " $1; listed[$3] = 1; next
    }
    {
      path = $1; lines = $2; limit = $3; inline = $4
      seen[path] = 1; size[path] = lines; over[path] = lines > limit; hasinline[path] = inline != 0
      if (mode != "check") next
      if (lines > limit) {
        if (!(path in ceil)) print path ": " lines " lines, over the " limit "-line budget; split it"
        else if (lines > ceil[path]) print path ": " lines " lines, over its allowlisted ceiling of " ceil[path] "; split it rather than raise the ceiling"
      } else if (path in ceil) print path ": " lines " lines, within the " limit "-line budget now; remove its entry from " list
      if (inline != 0 && !(path in inl)) print path ":" inline ": an inline test module; move it to its own file (#[cfg(test)] mod tests;)"
      if (inline == 0 && (path in inl)) print path ": no inline test module now; remove its inline-tests entry from " list
    }
    END {
      if (mode == "check") {
        for (p in listed) if (!(p in seen)) print p ": listed in " list " but not a tracked file; remove the entry"
        exit
      }
      for (i = 1; i <= n; i++) {
        split(order[i], f, " "); p = f[1]; k = f[2]
        if (!(p in seen)) continue
        if (k == "lines" && over[p]) print "lines " (size[p] < ceil[p] ? size[p] : ceil[p]) " " p
        if (k == "inline-tests" && hasinline[p]) print "inline-tests - " p
      }
    }
  ' <(printf '%s\n' "$listed") <(printf '%s\n' "$measured")
}

if [ -n "$update" ]; then
  { sed -n '/^#/p' "$list"; echo; compare update; } > "$list.new"
  mv "$list.new" "$list"
  echo "file-size: ceilings in $list lowered to the current sizes"
  exit 0
fi

problems=$(compare check | sort)

# Shrink-only against the base revision's list: no new entry, no higher ceiling.
if [ -n "$base" ]; then
  if old=$(git show "$base:$list" 2>/dev/null); then
    problems+=$'\n'$(LC_ALL=C awk -v list="$list" -v base="$base" '
      FNR == NR { if ($0 !~ /^[ \t]*(#|$)/) prev[$1 " " $3] = $2; next }
      $0 ~ /^[ \t]*(#|$)/ { next }
      !(($1 " " $3) in prev) { print list ": new entry \"" $0 "\" (not in " base "); the list only shrinks"; next }
      $1 == "lines" && $2 + 0 > prev[$1 " " $3] + 0 { print list ": " $3 " ceiling raised from " prev[$1 " " $3] " to " $2 " (vs " base "); the list only shrinks" }
    ' <(printf '%s\n' "$old") "$list")
  else
    echo "file-size: $base has no $list; skipping the shrink-only comparison"
  fi
fi

problems=$(grep . <<<"$problems" || true)
if [ -n "$problems" ]; then
  echo "$problems"
  exit 1
fi
echo "file-size: ok ($(grep -c . <<<"$listed") allowlisted exceptions)"
