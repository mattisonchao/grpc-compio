#!/usr/bin/env python3
"""Check line and region coverage of the library crates against the targets.

Reads the lcov file `just coverage` writes (lines) and, if given, the
llvm-cov JSON summary (regions), and reports per crate under crates/:

- line coverage of library code: every instrumented line, minus inline
  `#[cfg(test)] mod ... { ... }` blocks and the files of `#[cfg(test)] mod
  name;` modules, lines under a marker comment, and
  the entries of the allowlist;
- region coverage of whole files, from llvm-cov's full JSON export,
  with each source region counted once: covered when any instantiation of
  its function covers it (generic and async functions, and the unit-test
  and library builds, are instantiated separately). The raw
  per-instantiation count llvm-cov's own summary gives is printed beside
  it, for information; the target applies to the deduplicated count.

It fails when a crate is below --min-lines or --min-regions, unless
--report-only is given (or COVERAGE_REPORT_ONLY=1).

Marker comments exclude code that tests can't reach, each with a reason:

    // coverage: unreachable (the length was checked above)
    // coverage: platform (macOS only)

A marker on a line of code excludes that line; a marker on a line of its own
excludes the next line of code. Either way, when that line opens a block or a
multi-line expression, the lines indented deeper than it and the closing line
at its indentation are excluded too (rustfmt's layout makes the indentation
reliable). Kinds: unreachable, platform. A marker that excludes no uncovered
line is reported as stale.

The allowlist (coverage-allowlist.toml) excludes whole files or line ranges:

    [[exclude]]
    path = "crates/grpc-compio-xds/src/control_plane/ads.rs"  # glob
    reason = "test-support control plane; covered by the xDS interop job"
    # lines = [10, 40]   # optional, inclusive; whole file when absent

Every entry needs a reason. An entry that matches no instrumented file is
an error.

--compare OTHER.lcov adds columns for a second run (e.g. compio-sim) and
their union, and --min-compare-ratio fails when the second run's line
coverage of a crate is below that fraction of the first's.
"""

import argparse
import atexit
import fnmatch
import json
import os
import re
import sys
import tomllib
from collections import defaultdict
from pathlib import Path

MARKER = re.compile(r"//\s*coverage:\s*([a-z-]+)\s*(?:\((.*)\))?\s*$")
KINDS = {"unreachable", "platform"}
CFG_TEST = re.compile(r"^\s*#\[cfg\(test\)\]\s*$")
MOD_DECL = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;\s*$")
MOD_OPEN = re.compile(r"^(\s*)(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{\s*$")
CLOSERS = ("}", ")", "]")


def parse_lcov(path):
    """{source file: {line: hit count}} from an lcov file."""
    files = {}
    cur = None
    with open(path) as f:
        for raw in f:
            line = raw.strip()
            if line.startswith("SF:"):
                cur = files.setdefault(line[3:], {})
            elif line.startswith("DA:") and cur is not None:
                num, count = line[3:].split(",")[:2]
                n = int(num)
                cur[n] = max(cur.get(n, 0), int(count))
            elif line == "end_of_record":
                cur = None
    return files


def indent(s):
    return len(s) - len(s.lstrip())


def code_part(s):
    """The line without a trailing // comment (good enough for markers)."""
    i = s.find("//")
    return s if i < 0 else s[:i]


def span_end(lines, start):
    """Last line (0-based) of the item that starts at `start`.

    The item is the start line, every following line indented deeper (or
    blank), and one closing line at the start line's indentation. A closing
    `)` that opens a body (`) -> T {`, as rustfmt ends a long signature)
    continues the item into that body.
    """
    base = indent(lines[start])
    end = start
    i = start + 1
    while i < len(lines):
        s = lines[i]
        if not s.strip():
            i += 1
            continue
        if indent(s) > base:
            end = i
            i += 1
            continue
        if indent(s) == base and s.strip().startswith(CLOSERS):
            end = i
            if s.strip().startswith(")") and code_part(s).rstrip().endswith("{"):
                i += 1
                continue
        break
    return end


class SourceInfo:
    """Excluded lines and markers of one source file."""

    def __init__(self, path):
        self.excluded = set()  # 1-based lines not counted
        self.markers = []  # (marker line, first, last, kind, reason)
        self.errors = []
        try:
            text = Path(path).read_text()
        except OSError as e:
            self.errors.append(f"{path}: can't read: {e}")
            return
        lines = text.split("\n")
        self._test_modules(lines)
        self._markers(path, lines)

    def _test_modules(self, lines):
        for i, s in enumerate(lines):
            m = MOD_OPEN.match(s)
            if not m:
                continue
            # #[cfg(test)] within the attributes right above the mod.
            j = i - 1
            is_test = False
            while j >= 0 and lines[j].strip().startswith(("#[", "//")):
                if CFG_TEST.match(lines[j]):
                    is_test = True
                j -= 1
            if not is_test:
                continue
            for k in range(j + 1, span_end(lines, i) + 1):
                self.excluded.add(k + 1)

    def _markers(self, path, lines):
        for i, s in enumerate(lines):
            if "coverage:" not in s:
                continue
            m = MARKER.search(s)
            if not m:
                continue
            kind, reason = m.group(1), (m.group(2) or "").strip()
            where = f"{path}:{i + 1}"
            if kind not in KINDS:
                self.errors.append(f"{where}: unknown coverage marker kind '{kind}'")
                continue
            if not reason:
                self.errors.append(f"{where}: coverage marker without a (reason)")
                continue
            start = i
            if not code_part(s).strip():
                start = i + 1
                while start < len(lines) and (
                    not lines[start].strip() or lines[start].strip().startswith("//")
                ):
                    start += 1
                if start >= len(lines):
                    self.errors.append(f"{where}: coverage marker at end of file")
                    continue
            end = span_end(lines, start)
            for k in range(start, end + 1):
                self.excluded.add(k + 1)
            self.markers.append((i + 1, start + 1, end + 1, kind, reason))


def test_module_files(root):
    """Files of modules declared `#[cfg(test)] mod name;`, and every file
    under them: test code kept in files of its own."""
    files, dirs = set(), set()
    for src in Path(root, "crates").glob("*/src/**/*.rs"):
        try:
            lines = src.read_text().split("\n")
        except OSError:
            continue
        for i, line in enumerate(lines):
            m = MOD_DECL.match(line)
            if not m:
                continue
            j = i - 1
            is_test = False
            while j >= 0 and lines[j].strip().startswith(("#[", "//")):
                if CFG_TEST.match(lines[j]):
                    is_test = True
                j -= 1
            if not is_test:
                continue
            base = src.parent if src.name in ("lib.rs", "main.rs", "mod.rs") else src.with_suffix("")
            name = m.group(1)
            files.add(os.path.relpath(base / f"{name}.rs", root))
            files.add(os.path.relpath(base / name / "mod.rs", root))
            dirs.add(os.path.relpath(base / name, root) + "/")
    return files, dirs


def load_allowlist(path):
    if not path or not os.path.exists(path):
        return [], []
    with open(path, "rb") as f:
        data = tomllib.load(f)
    entries, errors = [], []
    for n, e in enumerate(data.get("exclude", []), 1):
        p, reason = e.get("path"), (e.get("reason") or "").strip()
        if not p or not reason:
            errors.append(f"{path}: entry {n} needs a path and a reason")
            continue
        lines = e.get("lines")
        if lines is not None and (
            len(lines) != 2 or not all(isinstance(x, int) for x in lines) or lines[0] > lines[1]
        ):
            errors.append(f"{path}: entry {n} ({p}): lines must be [first, last]")
            continue
        entries.append({"path": p, "reason": reason, "lines": lines, "hits": 0})
    return entries, errors


# Crates that are never published, whatever their Cargo.toml says; any
# crate with `publish = false` is left out too.
UNPUBLISHED = {"grpc-compio-e2e"}
PUBLISH_FALSE = re.compile(r"^\s*publish\s*=\s*false\s*$", re.M)
_published = {}


def published(crate, root):
    if crate not in _published:
        try:
            manifest = Path(root, "crates", crate, "Cargo.toml").read_text()
        except OSError:
            manifest = ""
        _published[crate] = crate not in UNPUBLISHED and not PUBLISH_FALSE.search(manifest)
    return _published[crate]


def crate_of(rel, root="."):
    """The published library crate under crates/ that `rel` belongs to."""
    parts = rel.split("/")
    if len(parts) > 2 and parts[0] == "crates" and published(parts[1], root):
        return parts[1]
    return None


def relative(path, root):
    try:
        return os.path.relpath(path, root)
    except ValueError:
        return path


class Run:
    """Library-line coverage of one lcov file, after exclusions."""

    def __init__(self, lcov, root, allowlist, sources):
        self.files = {}  # rel path -> {line: count}, library lines only
        self.raw = {}  # rel path -> {line: count}, before exclusions
        test_files, test_dirs = test_module_files(root)
        for abs_path, das in parse_lcov(lcov).items():
            rel = relative(abs_path, root)
            if crate_of(rel, root) is None:
                continue
            if rel in test_files or rel.startswith(tuple(test_dirs)):
                continue
            self.raw[rel] = das
            info = sources.setdefault(rel, SourceInfo(os.path.join(root, rel)))
            kept = {}
            for line, count in das.items():
                if line in info.excluded:
                    continue
                if any(allowed(e, rel, line) for e in allowlist):
                    continue
                kept[line] = count
            self.files[rel] = kept

    def per_crate(self):
        out = defaultdict(lambda: [0, 0])
        for rel, das in self.files.items():
            c = out[crate_of(rel)]
            c[0] += sum(1 for v in das.values() if v > 0)
            c[1] += len(das)
        return out


def allowed(entry, rel, line):
    if not fnmatch.fnmatchcase(rel, entry["path"]):
        return False
    lines = entry["lines"]
    if lines is None or lines[0] <= line <= lines[1]:
        entry["hits"] += 1
        return True
    return False


# llvm-cov export: a region is [line_start, col_start, line_end, col_end,
# count, file_id, expanded_file_id, kind]; kind 0 is a code region.
CODE_REGION = 0


def merge_regions(functions, keep):
    """Code regions deduplicated by source span: {(file, span): covered}.

    llvm-cov counts each instantiation of a function separately: a generic
    or async function once per instantiation, and every function once in
    the unit-test build and once in the library build the integration
    tests link. A span counts once here, and is covered when any
    instantiation covers it, as lcov already merges lines. `keep(filename)`
    picks the files to count.
    """
    spans = {}
    for fn in functions:
        names = fn["filenames"]
        for r in fn["regions"]:
            if r[7] != CODE_REGION:
                continue
            name = names[r[5]]
            if not keep(name):
                continue
            key = (name, r[0], r[1], r[2], r[3])
            spans[key] = spans.get(key, False) or r[4] > 0
    return spans


def regions_per_crate(json_path, root):
    """Per crate: (deduplicated regions, raw per-instantiation regions).

    The deduplicated counts need llvm-cov's full JSON export (with
    functions); from a summary-only export they are None and the raw
    counts stand in.
    """
    raw = defaultdict(lambda: [0, 0])
    test_files, test_dirs = test_module_files(root)
    with open(json_path) as f:
        data = json.load(f)

    def crate_for(filename):
        rel = relative(filename, root)
        if rel in test_files or rel.startswith(tuple(test_dirs)):
            return None
        return crate_of(rel, root)

    have_functions = False
    functions = []
    # `files` honors llvm-cov's --ignore-filename-regex; `functions` doesn't,
    # so regions count only in the files `files` lists.
    kept = set()
    for d in data["data"]:
        for fe in d["files"]:
            c = crate_for(fe["filename"])
            if c is None:
                continue
            kept.add(fe["filename"])
            r = fe["summary"]["regions"]
            raw[c][0] += r["covered"]
            raw[c][1] += r["count"]
        if "functions" in d:
            have_functions = True
            functions.extend(d["functions"])
    if not have_functions:
        return None, raw
    dedup = defaultdict(lambda: [0, 0])
    for (name, *_), covered in merge_regions(functions, lambda n: n in kept).items():
        c = crate_for(name)
        dedup[c][0] += covered
        dedup[c][1] += 1
    return dedup, raw


def pct(covered, total):
    return 100.0 if total == 0 else 100.0 * covered / total


def fmt(covered, total):
    return f"{pct(covered, total):6.2f}% {covered}/{total}"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("lcov")
    ap.add_argument("--json", help="llvm-cov JSON export (--summary-only) for regions")
    ap.add_argument("--allowlist", default="coverage-allowlist.toml")
    ap.add_argument("--root", default=".")
    ap.add_argument("--min-lines", type=float, default=100.0)
    ap.add_argument("--min-regions", type=float, default=97.0)
    ap.add_argument("--report-only", action="store_true", default=os.environ.get("COVERAGE_REPORT_ONLY") == "1")
    ap.add_argument("--crate", action="append", help="limit the report to these crates")
    ap.add_argument("--uncovered", action="store_true", help="list uncovered library lines")
    ap.add_argument("--output", help="also write the report to this file")
    ap.add_argument("--compare", help="second lcov file (e.g. the compio-sim run)")
    ap.add_argument("--label", default="normal")
    ap.add_argument("--compare-label", default="sim")
    ap.add_argument(
        "--min-compare-ratio",
        type=float,
        help="fail when the compared run's line %% of a crate is below this fraction of the first run's",
    )
    args = ap.parse_args()
    root = os.path.abspath(args.root)
    if args.output:
        sys.stdout = Tee(sys.stdout, open(args.output, "w"))
        atexit.register(sys.stdout.flush)

    allowlist, errors = load_allowlist(os.path.join(root, args.allowlist))
    sources = {}
    run = Run(args.lcov, root, allowlist, sources)
    other = Run(args.compare, root, allowlist, sources) if args.compare else None
    for info in sources.values():
        errors.extend(info.errors)
    for e in allowlist:
        if e["hits"] == 0:
            errors.append(f"{args.allowlist}: '{e['path']}' {e['lines'] or ''} matches no instrumented line")

    lines = run.per_crate()
    regions, raw_regions = regions_per_crate(args.json, root) if args.json else (None, None)
    if regions is None:
        regions = raw_regions
    crates = sorted(set(lines) | set(regions or {}))
    if args.crate:
        crates = [c for c in crates if c in args.crate]

    failures = []
    header = f"{'crate':<24} {args.label + ' lines':>24}"
    if regions is not None:
        header += f" {'regions':>24}"
    if raw_regions is not None and regions is not raw_regions:
        header += f" {'regions (raw)':>24}"
    if other:
        header += f" {args.compare_label + ' lines':>24} {'union lines':>24}"
    print(header)
    tot = [0, 0]
    rtot = [0, 0]
    xtot = [0, 0]
    for c in crates:
        cov, total = lines.get(c, [0, 0])
        tot[0] += cov
        tot[1] += total
        row = f"{c:<24} {fmt(cov, total):>24}"
        if pct(cov, total) < args.min_lines:
            failures.append(f"{c}: lines {pct(cov, total):.2f}% < {args.min_lines}%")
        if regions is not None:
            rc, rt = regions.get(c, [0, 0])
            rtot[0] += rc
            rtot[1] += rt
            row += f" {fmt(rc, rt):>24}"
            if pct(rc, rt) < args.min_regions:
                failures.append(f"{c}: regions {pct(rc, rt):.2f}% < {args.min_regions}%")
        if raw_regions is not None and regions is not raw_regions:
            xc, xt = raw_regions.get(c, [0, 0])
            xtot[0] += xc
            xtot[1] += xt
            row += f" {fmt(xc, xt):>24}"
        if other:
            oc, ot = other.per_crate().get(c, [0, 0])
            uc, ut = union_crate(run, other, c)
            row += f" {fmt(oc, ot):>24} {fmt(uc, ut):>24}"
            if args.min_compare_ratio is not None and pct(oc, ot) < args.min_compare_ratio * pct(cov, total):
                failures.append(
                    f"{c}: {args.compare_label} lines {pct(oc, ot):.2f}% < "
                    f"{args.min_compare_ratio} x {args.label} {pct(cov, total):.2f}%"
                )
        print(row)
    row = f"{'total':<24} {fmt(*tot):>24}"
    if regions is not None:
        row += f" {fmt(*rtot):>24}"
    if raw_regions is not None and regions is not raw_regions:
        row += f" {fmt(*xtot):>24}"
    print(row)

    if args.uncovered:
        print("\nUncovered library lines:")
        for rel in sorted(run.files):
            if args.crate and crate_of(rel) not in args.crate:
                continue
            missing = sorted(n for n, v in run.files[rel].items() if v == 0)
            if missing:
                print(f"{rel}: {ranges(missing)}")

    stale = []
    for rel, info in sorted(sources.items()):
        for m_line, first, last, kind, reason in info.markers:
            runs = [r for r in (run, other) if r is not None]
            if not any(
                cnt == 0 for r in runs for n, cnt in r.raw.get(rel, {}).items() if first <= n <= last
            ):
                stale.append(f"{rel}:{m_line}: coverage: {kind} ({reason}) excludes no uncovered line")
    if stale:
        print("\nStale markers (warning):")
        for s in stale:
            print("  " + s)

    if errors:
        print("\nErrors:")
        for e in errors:
            print("  " + e)
    if failures:
        print(f"\nBelow target (lines {args.min_lines}%, regions {args.min_regions}%):")
        for f in failures:
            print("  " + f)
    if errors or (failures and not args.report_only):
        sys.exit(1)
    if failures:
        print("report-only: not failing")


class Tee:
    """Writes to several streams."""

    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)

    def flush(self):
        for st in self.streams:
            st.flush()


def union_crate(a, b, crate):
    cov = total = 0
    for rel in set(a.files) | set(b.files):
        if crate_of(rel) != crate:
            continue
        la, lb = a.files.get(rel, {}), b.files.get(rel, {})
        for n in set(la) | set(lb):
            total += 1
            if la.get(n, 0) > 0 or lb.get(n, 0) > 0:
                cov += 1
    return cov, total


def ranges(nums):
    out = []
    start = prev = nums[0]
    for n in nums[1:]:
        if n == prev + 1:
            prev = n
            continue
        out.append(f"{start}" if start == prev else f"{start}-{prev}")
        start = prev = n
    out.append(f"{start}" if start == prev else f"{start}-{prev}")
    return ", ".join(out)


if __name__ == "__main__":
    main()
