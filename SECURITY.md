# Security policy

## Reporting a vulnerability

Report security issues privately through GitHub:
[open a private vulnerability report](https://github.com/mattisonchao/grpc-compio/security/advisories/new)
(the repository's **Security** tab, then **Report a vulnerability**). Please
don't open a public issue, pull request or discussion for them.

Include what you can of:

- the affected crates and versions;
- what an attacker can do (crash a server, exhaust memory, bypass
  authorization, ...) and what they need to do it (a client connection, a
  malicious peer, a crafted proto);
- a reproduction: code, a packet capture, or a failing test.

## What to expect

- We acknowledge the report within 3 working days.
- We send a first assessment (whether it is a vulnerability, its severity, and
  a plan) within 10 working days.
- We keep you posted until it is fixed, agree on a disclosure date with you,
  and credit you in the advisory unless you'd rather not be named.

Fixes ship as patch releases of the supported versions below, with a GitHub
security advisory (and a RustSec advisory where it applies) published when
the fix is out.

## Supported versions

Security fixes go to the latest minor release and the one before it.

| Version | Security fixes |
|---|---|
| 0.7.x | yes |
| 0.6.x | yes |
| older | no; upgrade to 0.7 |

Every crate of the project (grpc-compio, grpc-compio-build, and the companion
crates) shares the version number, so the table covers them all. See
[STABILITY.md](STABILITY.md) for the versioning policy.
