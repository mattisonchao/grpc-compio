# Stability policy

How grpc-compio versions its crates, and what an upgrade can break.

## Versions before 1.0

grpc-compio follows [Semantic Versioning](https://semver.org/) as Cargo
applies it to 0.x versions:

- **A minor release (0.8 → 0.9) may break the public API.** Cargo doesn't pick
  it up on its own: `grpc-compio = "0.8"` stays on 0.8.x.
- **A patch release (0.8.0 → 0.8.1) never breaks it.** Patches add fixes and,
  at most, new items that break nothing.

The public API of each crate is tracked in `api/` (see
[CONTRIBUTING.md](CONTRIBUTING.md#public-api-snapshots)), so every change to
it is visible when it is made.

Behaviour on the wire follows the gRPC protocol and gRFCs. Where gRPC
implementations differ, grpc-compio follows gRPC C++; a default changed to
match it is called out in the release notes like an API change.

## Upgrading

Every release has its notes on [GitHub Releases](https://github.com/mattisonchao/grpc-compio/releases).
A release that breaks anything has an **Upgrading** section listing each
removal, rename or changed default and what to use instead.

## Minimum supported Rust version

The MSRV is **Rust 1.95**, checked in CI. It is raised only in a minor
release, never in a patch, and the release notes say so under Upgrading.

## Companion crates

grpc-compio-build, -health, -reflection, -channelz, -orca, -logging, -otel,
-rls, -xds and -fault are versioned in lockstep with grpc-compio: every
release publishes all of them with the same version. Use the same version of
each crate you depend on; mixing versions (say grpc-compio 0.7 with
grpc-compio-health 0.6) isn't supported.

## Road to 1.0

1.0 is the release after which the public API only grows: no removal,
rename or changed signature until 2.0. It ships when every criterion below
holds. The open ones are tracked on GitHub under the 1.0 milestone.

### 1. The API is frozen, and the freeze is checked

- Every public item follows the API conventions in `style/api.md` (tonic's
  names where tonic has the item, gRPC C++'s behaviour where defaults
  differ) and has docs with an example where one helps.
- Every crate's public API is in its `api/*.txt` snapshot, and CI fails when
  the code and the snapshot disagree (the Public API workflow).
- cargo-semver-checks runs on every pull request against the latest release
  and fails on a breaking change that the release's version doesn't allow.
- Two minor releases in a row (for example 0.11 and 0.12) ship without a
  breaking change to grpc-compio, grpc-compio-build or grpc-compio-health.
  The second is released as 1.0.0-rc.1, and 1.0.0 follows after at least
  six weeks without a breaking change.
- Nothing `#[doc(hidden)]` is needed to use a public feature. The `rt`
  module is either stabilized or stays hidden with tests as its only users.
- Types from other crates in the public API come only from crates that are
  1.0 or later (`bytes`, `http`, `serde_json`, `rustls-pki-types`), or
  sit behind a feature named after that crate (as `prost` is), so that
  their next major version can come as a new feature instead of a breaking
  change. `futures-core` and the `tokio` I/O traits in `Connector` and
  `Accepted` need the same decision. The OpenTelemetry types stay in
  grpc-compio-otel, which isn't 1.0 (see below). compio's own types (`compio-io` in
  `transport::CompioIo`) are the one exception still open: they stay in
  the API only as long as compio itself is the runtime grpc-compio is
  built on, and a new compio minor version is a grpc-compio minor version
  until compio reaches 1.0.

### 2. The behaviour is checked against the other implementations

- The interop suite runs in both directions against gRPC C++, grpc-go,
  grpc-java and tonic on every release.
- Every gRFC in [the compatibility table](skills/reference/compatibility.md#grfcs)
  that both gRPC C++ and tonic implement, or that gRPC C++ implements and
  users need, is supported, or the table says why not.
- The test suite runs on compio and on compio-sim, with the coverage gate,
  fuzzing and the end-to-end and soak jobs green on the release commit.

### 3. MSRV policy

- The MSRV is in `rust-version` in each crate's `Cargo.toml` and is checked
  in CI (the msrv job).
- It is raised only in a minor release, never in a patch release, and the
  release notes say so under Upgrading.
- From 1.0 on, the MSRV is a stable Rust released at least six months
  before the grpc-compio release that adopts it. Before 1.0 the same rule
  is the goal, but a dependency may force a newer one.

### 4. Support window

| | Before 1.0 | From 1.0 |
|---|---|---|
| Bug fixes | the latest minor release | the latest minor release |
| Security fixes | the latest minor release and the one before it | the latest minor release, and the one before it for six months after its successor ships |
| Old major version | n/a | security fixes for twelve months after the next major release |

A fix ships as a patch release of each supported line. [SECURITY.md](SECURITY.md)
lists the supported versions now and how security fixes and advisories are
published.

### 5. Companion crates

All crates keep one version number and are released together (see
[Companion crates](#companion-crates)). At 1.0 they split into two groups:

- **1.0 with grpc-compio:** grpc-compio-build, grpc-compio-health and
  grpc-compio-reflection. Their APIs are small and follow protocols that
  don't change.
- **Stay 0.x until their own criteria hold:** grpc-compio-xds,
  grpc-compio-rls, grpc-compio-orca, grpc-compio-channelz,
  grpc-compio-logging, grpc-compio-otel and grpc-compio-fault. They follow
  gRFCs and APIs (xDS, OpenTelemetry) that still change. They keep
  working with every grpc-compio 1.x release; each one's minor version
  changes when its own API breaks, and its release notes say which
  grpc-compio versions it needs.
