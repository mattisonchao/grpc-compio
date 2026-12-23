# Releasing grpc-compio

From 0.13.1 and 0.14.0 on, a release is a pull request: the release commit
(the version, the CHANGELOG entry, SECURITY.md's table and the dependency
snippets) goes through review and CI like any other change, and pushing its
tag publishes it. Earlier releases, 0.13.0 included, were a release commit
pushed straight to `main`, then tagged.

Versions ship in order, and a version ships only when every feature planned
for it is implemented and tested on both runtimes ([AGENTS.md](AGENTS.md#releases)).
Every crate shares the version number and is published together.

## Branches

```mermaid
gitGraph
    commit id: "0.13 work"
    commit id: "release 0.13.0" tag: "v0.13.0"
    branch release/0.13
    commit id: "fix (cherry-pick)"
    commit id: "release 0.13.1" tag: "v0.13.1"
    checkout main
    commit id: "main moves to 0.14.0"
    commit id: "fix"
```

- `main` carries the next minor version: right after `vX.Y.0` is tagged, a
  pull request moves every crate to `X.(Y+1).0` (`just release-version`), so
  the semver check compares `main` with the release.
- `release/X.Y` is cut from the `vX.Y.0` tag when the first patch is needed.
  A fix lands on `main` first, then a pull request cherry-picks it onto
  `release/X.Y` (one commit per issue, `Fixes #N` or `Refs #N`, keeps the
  cherry-picks clean). A patch adds no API; the semver check holds it to that.
- Both are protected the same way (see [Branch protection](#branch-protection)).

## A minor release (X.Y.0), from main

1. **Prepare.** With every planned issue closed and the milestone labeled,
   on an up-to-date `main`:

   ```sh
   just release-prep 0.14.0
   ```

   [scripts/release/prep.sh](scripts/release/prep.sh) checks the version is
   0.14.0 (it already is on `main`), drafts the CHANGELOG entry from the
   milestone (`just release-notes`) and dates it today, moves the
   supported-versions table in [SECURITY.md](SECURITY.md) to 0.14 and the
   dependency snippets in README.md and `skills/` to `"0.14"`, and commits
   `release: version 0.14.0 and its CHANGELOG entry, dated ...` (signed off)
   on a new branch `release-prep/0.14.0`. It pushes nothing.
2. **Write and check.** Write the entry's Highlights and Upgrading sections
   (amend the commit), then run the local release gate:

   ```sh
   just release-check    # check, semver, docs.rs, interop, publish-check
   ```

3. **Pull request.** Push the branch and open the pull request against
   `main` (prep.sh prints the commands). CI runs as on any pull request; add
   the `ci:macos` label so macOS runs before the merge too.
4. **Merge** it (rebase) once the required checks pass. The push to `main`
   runs every pipeline, macOS included. Push nothing else to `main` until
   those runs have started: a waiting run is replaced by a newer push, and
   the release needs the release commit's own runs.
5. **Tag.** When CI has passed on the merged commit:

   ```sh
   just release-tag 0.14.0          # checks, prints the commands
   just release-tag 0.14.0 --push   # checks, tags, pushes the tag
   ```

   [scripts/release/tag.sh](scripts/release/tag.sh) finds the release commit
   on `origin/main`, checks its version, that the tag is new and that Lint,
   Unit, Integration and macOS all passed on it, then pushes `v0.14.0`.
6. **Publish.** The tag runs [release.yml](.github/workflows/release.yml),
   which checks the same CI results and the version again, publishes every
   crate to crates.io in dependency order (Trusted Publishing, no stored
   token) and creates the GitHub release from the CHANGELOG entry. A crate
   that failed to publish is retried with `gh run rerun <id>`: crates already
   on crates.io are skipped. A new crate needs its Trusted Publishing entry
   on crates.io first.
7. **Next cycle.** A pull request moves `main` to the next minor:

   ```sh
   git switch -c version-0.15.0 origin/main
   just release-version 0.15.0
   git commit -s -am "version: main moves to 0.15.0"
   ```

## A patch release (X.Y.Z), from release/X.Y

The same steps on the release branch:

```sh
git switch release/0.14          # cut from v0.14.0 the first time
just release-prep 0.14.1         # sets 0.14.1, the CHANGELOG entry; no SECURITY.md change
# pull request against release/0.14, merge, CI passes on release/0.14
just release-tag 0.14.1 --push
```

A patch of an older line (0.13.5 after 0.14.0) is not marked the latest
GitHub release. Its CHANGELOG entry is brought to `main` by a pull request,
so `main`'s CHANGELOG lists every release.

## What CI checks

Three pipelines run on every pull request and on every push to `main` and
`release/*`; each has one aggregate check, which branch protection requires:

| Pipeline | Workflow | Required check | What it runs |
|---|---|---|---|
| CI – Lint | [ci.yml](.github/workflows/ci.yml) | `lint-result` | fmt and the no-build checks, commit sign-off, clippy, docs, client-only and server-only builds, MSRV (1.95 and 1.99), public API snapshots, semver, cargo-deny, the docs.rs build |
| CI – Unit (white box) | [unit.yml](.github/workflows/unit.yml) | `unit-result` | each crate's unit tests (`just test-unit`), the polling driver's, and library coverage |
| CI – Integration (black box, simulation) | [integration.yml](.github/workflows/integration.yml) | `integration-result` | the integration tests and doctests (`just test-integration`), the default-features suite, the polling driver's; the sim e2e scenarios (64 seeds, each replayed); the examples; the otel histograms |

Not required:

| Workflow | When | Why not required |
|---|---|---|
| [CI – macOS](.github/workflows/macos.yml) | pushes to `main` and `release/*`, nightly, pull requests labeled `ci:macos` | GitHub's macOS runners are sometimes not assigned for 15 minutes, and GitHub then cancels the job with no step run. [macos-retry.yml](.github/workflows/macos-retry.yml) reruns such a run (up to three attempts). A release still needs it green |
| [CI – Benchmark](.github/workflows/benchmark.yml) | pushes to `main` and `release/*`, pull requests labeled `benchmark` | the head's server against the last release's, both driven by the release's client (`just bench-versions`); a regression fails the run and opens or comments on the `performance-regression` issue, but shared runners are noisy |
| Nightly | schedule | the deep sim sweep (10,000 seeds), fuzzing, Miri and sanitizers, the soak run, the interop matrix, the nightly benchmarks against tonic and gRPC C++, advisories |

The release workflow publishes only a commit whose Lint, Unit, Integration
and macOS push runs all passed.

## Branch protection

From 0.13.1 on, `main` and `release/*` take changes only through pull
requests. [scripts/ci/branch-protection.sh](scripts/ci/branch-protection.sh)
sets it up as GitHub rulesets (run it without `--apply` to see what it
sends):

- **main and release branches:** no direct push, force-push or deletion;
  linear history; a pull request with its review threads resolved, merged by
  rebase or squash; `lint-result`, `unit-result` and `integration-result`
  passing. No approval count while the project has one maintainer; no
  bypass.
- **release tags (`v*`):** only repository admins create one; none is moved
  or deleted.
- **Settings:** no merge commits, auto-merge on, head branches deleted after
  merging.
