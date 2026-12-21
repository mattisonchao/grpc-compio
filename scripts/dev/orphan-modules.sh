#!/usr/bin/env bash
# Fails on any tracked .rs file of a workspace package that no crate
# reaches: no `mod` declaration, `#[path]` attribute or `include!("...")`
# leads to it from a target root (lib, bins, tests, benches, examples,
# build script). Such a file is silently dead: it neither compiles nor runs,
# so its tests stop running without a failure (a split that drops a
# `mod tests;` line, for example). Part of `just module-files`.
#
#   scripts/dev/orphan-modules.sh
#
# No build: target roots come from `cargo metadata --no-deps`, and the rest
# is bash, jq and POSIX awk. cfg attributes are ignored, so a module behind
# a cfg still counts as reached.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
root=$PWD

# Files the scan can't see reached, with the reason.
allowlist=(
)

meta=$(cargo metadata --no-deps --format-version 1)
# Package directories of the workspace members, and their target roots.
mapfile -t members < <(jq -r '.packages[].manifest_path' <<<"$meta" | xargs -n1 dirname | sed "s|^$root/||" | sort -u)
mapfile -t roots < <(jq -r '.packages[].targets[].src_path' <<<"$meta" | sed "s|^$root/||" | sort -u)
# Every package directory, members or not (a nested non-member package owns
# its own files).
mapfile -t packages < <(git ls-files '*Cargo.toml' | xargs -n1 dirname | sort -u)

# The package directory that owns `file`: the longest one containing it.
owner() {
  local best= p
  for p in "${packages[@]}"; do
    if [ "$p" = . ] || [[ "$1" == "$p/"* ]]; then
      [ ${#p} -gt ${#best} ] || [ -z "$best" ] && best=$p
    fi
  done
  echo "$best"
}

# Prints the module declarations of one file, one per line:
#   MOD <inline prefix> <name> <#[path] value or ->
#   INC <include!() path>
# The inline prefix is the chain of inline `mod a { .. }` blocks the
# declaration sits in ("a/b", or "-" at the top level).
declarations() {
  LC_ALL=C awk '
    # Blanks comments, strings and char literals out of one line.
    function clean(s,    out, i, n, c, d) {
      out = ""; n = length(s); i = 1
      while (i <= n) {
        c = substr(s, i, 1); d = substr(s, i + 1, 1)
        if (incomment) { if (c == "*" && d == "/") { incomment = 0; i += 2 } else i++; continue }
        if (instring) { if (c == "\\") { i += 2; continue } if (c == "\"") { instring = 0; out = out "\"\"" } i++; continue }
        if (c == "/" && d == "/") break
        if (c == "/" && d == "*") { incomment = 1; i += 2; continue }
        if (c == "\"") { instring = 1; i++; continue }
        if (c == "\x27" && substr(s, i + 2, 1) == "\x27") { i += 3; continue }
        if (c == "\x27" && d == "\\" && substr(s, i + 3, 1) == "\x27") { i += 4; continue }
        out = out c; i++
      }
      return out
    }
    {
      raw = $0
      # #[path = "..."] (read from the raw line: clean() blanks strings).
      if (raw ~ /^[ \t]*#\[path[ \t]*=[ \t]*"[^"]*"[ \t]*\]/) {
        p = raw; sub(/^[ \t]*#\[path[ \t]*=[ \t]*"/, "", p); sub(/".*/, "", p); pendingpath = p; next
      }
      if (raw ~ /include!\([ \t]*"[^"]*\.rs"[ \t]*\)/) {
        p = raw; sub(/.*include!\([ \t]*"/, "", p); sub(/".*/, "", p); print "INC " p
      }
      line = clean(raw)
      if (line ~ /^[ \t]*$/) next
      if (line ~ /^[ \t]*#/) next   # other attributes keep a pending #[path]
      prefix = "-"
      for (k = 1; k <= depth; k++) prefix = (k == 1 ? "" : prefix "/") stack[k]
      if (line ~ /^[ \t]*(pub(\([^)]*\))?[ \t]+)?mod[ \t]+(r#)?[A-Za-z_][A-Za-z_0-9]*[ \t]*;/) {
        n = line; sub(/^[ \t]*(pub(\([^)]*\))?[ \t]+)?mod[ \t]+(r#)?/, "", n); sub(/[ \t]*;.*/, "", n)
        print "MOD " prefix " " n " " (pendingpath == "" ? "-" : pendingpath)
      } else if (line ~ /^[ \t]*(pub(\([^)]*\))?[ \t]+)?mod[ \t]+(r#)?[A-Za-z_][A-Za-z_0-9]*[ \t]*\{/) {
        n = line; sub(/^[ \t]*(pub(\([^)]*\))?[ \t]+)?mod[ \t]+(r#)?/, "", n); sub(/[ \t]*\{.*/, "", n)
        depth++; stack[depth] = n; opened[depth] = level
      }
      pendingpath = ""
      # Track braces to know when an inline module ends.
      tmp = line; o = gsub(/\{/, "", tmp); tmp = line; c = gsub(/\}/, "", tmp)
      level += o - c
      while (depth > 0 && level <= opened[depth]) depth--
    }
  ' "$1"
}

declare -A reached=()
queue=()
for r in "${roots[@]}"; do
  [ -f "$r" ] || continue   # generated or outside the repository
  reached[$r]=root; queue+=("$r")
done

# Marks the first existing candidate as reached; returns 1 if none exists.
reach() {
  local c
  for c in "$@"; do
    c=$(realpath -m --relative-to="$root" "$c")
    if [ -f "$c" ]; then
      if [ -z "${reached[$c]:-}" ]; then reached[$c]=1; queue+=("$c"); fi
      return 0
    fi
  done
  return 1
}

i=0
while [ "$i" -lt "${#queue[@]}" ]; do
  f=${queue[$i]}; i=$((i + 1))
  dir=$(dirname "$f"); stem=$(basename "$f" .rs)
  # Children of lib.rs, main.rs, mod.rs and target roots sit next to the
  # file; children of foo.rs sit in foo/. Both are tried, the right one first.
  if [ "${reached[$f]}" = root ] || [ "$stem" = mod ] || [ "$stem" = lib ] || [ "$stem" = main ]; then
    bases=("$dir" "$dir/$stem")
  else
    bases=("$dir/$stem" "$dir")
  fi
  while read -r kind a b c; do
    case "$kind" in
      INC) reach "$dir/$a" || true ;;
      MOD)
        sub=; [ "$a" = - ] || sub="/$a"
        if [ "$c" != - ]; then
          # #[path] is relative to the file's directory (inside an inline
          # module, to that module's directory).
          reach "$dir$sub/$c" "${bases[0]}$sub/$c" || echo "$f: mod $b: #[path = \"$c\"] names no file" >&2
        else
          reach "${bases[0]}$sub/$b.rs" "${bases[0]}$sub/$b/mod.rs" "${bases[1]}$sub/$b.rs" "${bases[1]}$sub/$b/mod.rs" \
            || echo "$f: mod $b: no file for it" >&2
        fi
        ;;
    esac
  done < <(declarations "$f")
done

orphans=()
while IFS= read -r f; do
  [ -z "${reached[$f]:-}" ] || continue
  o=$(owner "$f")
  member=
  for m in "${members[@]}"; do [ "$m" = "$o" ] && member=1; done
  [ -n "$member" ] || continue
  skip=
  for a in "${allowlist[@]}"; do [ "$a" = "$f" ] && skip=1; done
  [ -n "$skip" ] || orphans+=("$f")
done < <(git ls-files '*.rs')

if [ "${#orphans[@]}" -gt 0 ]; then
  printf '%s: no mod declaration, #[path] or include! reaches it; it neither compiles nor runs\n' "${orphans[@]}"
  exit 1
fi
echo "orphan-modules: every .rs file is reached ($((${#reached[@]})) files)"
