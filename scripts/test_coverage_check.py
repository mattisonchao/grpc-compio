#!/usr/bin/env python3
"""Tests of scripts/coverage-check.py: the region merge and the extent of a
marked item (issue #46).

Run with `just coverage-check-test` (part of `just ci-lite`).
"""

import importlib.util
import json
import os
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("coverage_check", os.path.join(HERE, "coverage-check.py"))
cc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cc)


def region(line, col, end_line, end_col, count, file_id=0, kind=0):
    return [line, col, end_line, end_col, count, file_id, 0, kind]


class MergeRegions(unittest.TestCase):
    def test_a_span_covered_in_one_instantiation_counts_as_covered(self):
        functions = [
            {"filenames": ["a.rs"], "regions": [region(1, 1, 3, 2, 0), region(5, 1, 5, 9, 4)]},
            {"filenames": ["a.rs"], "regions": [region(1, 1, 3, 2, 7), region(5, 1, 5, 9, 0)]},
        ]
        spans = cc.merge_regions(functions, lambda name: True)
        self.assertEqual(len(spans), 2, "each span counts once")
        self.assertTrue(all(spans.values()), "covered by either instantiation")

    def test_a_span_no_instantiation_covers_stays_uncovered(self):
        functions = [
            {"filenames": ["a.rs"], "regions": [region(2, 1, 2, 5, 0)]},
            {"filenames": ["a.rs"], "regions": [region(2, 1, 2, 5, 0)]},
        ]
        self.assertEqual(cc.merge_regions(functions, lambda name: True), {("a.rs", 2, 1, 2, 5): False})

    def test_only_code_regions_of_kept_files_count(self):
        functions = [
            {
                "filenames": ["a.rs", "b.rs"],
                "regions": [
                    region(1, 1, 1, 2, 0, kind=3),  # a gap region
                    region(1, 1, 1, 2, 0, file_id=1),  # in a file not kept
                    region(4, 1, 4, 2, 1),
                ],
            }
        ]
        spans = cc.merge_regions(functions, lambda name: name == "a.rs")
        self.assertEqual(spans, {("a.rs", 4, 1, 4, 2): True})

    def test_the_gate_uses_merged_regions_and_keeps_the_raw_count(self):
        root = tempfile.mkdtemp()
        os.makedirs(os.path.join(root, "crates", "demo", "src"))
        with open(os.path.join(root, "crates", "demo", "Cargo.toml"), "w") as f:
            f.write('[package]\nname = "demo"\n')
        name = os.path.join(root, "crates", "demo", "src", "lib.rs")
        export = {
            "data": [
                {
                    "files": [{"filename": name, "summary": {"regions": {"covered": 1, "count": 2}}}],
                    "functions": [
                        {"filenames": [name], "regions": [region(1, 1, 1, 9, 0)]},
                        {"filenames": [name], "regions": [region(1, 1, 1, 9, 3)]},
                    ],
                }
            ]
        }
        path = os.path.join(root, "export.json")
        with open(path, "w") as f:
            json.dump(export, f)
        merged, raw = cc.regions_per_crate(path, root)
        self.assertEqual(merged["demo"], [1, 1])
        self.assertEqual(raw["demo"], [1, 2])


class SpanEnd(unittest.TestCase):
    def test_an_item_ends_at_its_closing_line(self):
        lines = ["if x {", "    a();", "}", "b();"]
        self.assertEqual(cc.span_end(lines, 0), 2)

    def test_a_long_signature_continues_into_its_body(self):
        lines = ["const fn f(", "    a: u8,", ") -> u8 {", "    a", "}", "fn g() {}"]
        self.assertEqual(cc.span_end(lines, 0), 4)

    def test_an_else_is_not_part_of_the_marked_if(self):
        lines = ["if x {", "    a();", "} else {", "    b();", "}"]
        self.assertEqual(cc.span_end(lines, 0), 2)


if __name__ == "__main__":
    unittest.main()
