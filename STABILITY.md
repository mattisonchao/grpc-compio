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
