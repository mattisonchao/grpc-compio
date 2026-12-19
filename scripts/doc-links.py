#!/usr/bin/env python3
"""Checks that every relative link in the repository's Markdown files points
at a file or directory that exists. External links (http, mailto, ...) and
pure #anchors are not checked, so the check needs no network.

Usage: scripts/doc-links.py [root]
"""

import os
import re
import subprocess
import sys

# [text](target) and [text](target "title"); images too.
INLINE = re.compile(r"\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
# [label]: target
REFERENCE = re.compile(r"^\s*\[[^\]]+\]:\s*<?(\S+?)>?(?:\s+.*)?$", re.M)
FENCE = re.compile(r"^(```|~~~).*?^\1", re.M | re.S)
CODE_SPAN = re.compile(r"`[^`\n]*`")
SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")


def markdown_files(root):
    out = subprocess.run(
        ["git", "-C", root, "ls-files", "-z", "*.md"],
        check=True, capture_output=True,
    ).stdout
    return [p for p in out.decode().split("\0") if p]


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "."
    broken = []
    files = markdown_files(root)
    for rel in files:
        path = os.path.join(root, rel)
        with open(path, encoding="utf-8") as f:
            text = f.read()
        text = FENCE.sub("", text)
        text = CODE_SPAN.sub("", text)
        targets = INLINE.findall(text) + REFERENCE.findall(text)
        for target in targets:
            if SCHEME.match(target) or target.startswith("#"):
                continue
            target = target.split("#", 1)[0].split("?", 1)[0]
            if not target:
                continue
            if target.startswith("/"):
                resolved = os.path.join(root, target.lstrip("/"))
            else:
                resolved = os.path.join(os.path.dirname(path), target)
            if not os.path.exists(resolved):
                broken.append(f"{rel}: {target}")
    for line in broken:
        print(f"broken link: {line}", file=sys.stderr)
    print(f"doc-links: {len(files)} files, {len(broken)} broken links")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
