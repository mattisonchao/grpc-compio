#!/bin/sh
# Prints a python3 (3.11 or newer, for tomllib) for the coverage checker:
# the one on PATH, else the newest in the nix store (the dev VM has no
# python3 on PATH). Fails with a message when there is none.
ok() { "$1" -c 'import sys, tomllib; sys.exit(sys.version_info < (3, 11))' 2>/dev/null; }
if command -v python3 >/dev/null 2>&1 && ok python3; then
    command -v python3
    exit 0
fi
for p in $(ls -d /nix/store/*-python3-3.*/bin/python3 2>/dev/null | sort -t- -k3 -V -r); do
    if ok "$p"; then
        echo "$p"
        exit 0
    fi
done
echo "coverage: needs python3 >= 3.11 on PATH (or in /nix/store) for scripts/coverage-check.py" >&2
exit 1
