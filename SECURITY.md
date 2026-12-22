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

Fixes ship as patch releases of the supported versions below; [How a fix is
published](#how-a-fix-is-published) has the steps, from the private fix to
the GitHub and RustSec advisories.

## Supported versions

Before 1.0, security fixes go to the latest minor release and the one
before it; bug fixes go to the latest minor release only. The
[road to 1.0](STABILITY.md#road-to-10) says how the window changes at 1.0.

| Version | Security fixes | Bug fixes |
|---|---|---|
| 0.11.x | yes | yes |
| 0.10.x | yes, until 0.12.0 ships | no |
| older | no; upgrade to 0.11 | no |

Each release updates this table. Every crate of the project (grpc-compio,
grpc-compio-build, and the companion crates) shares the version number, so
the table covers them all. See [STABILITY.md](STABILITY.md) for the
versioning policy.

## How a fix is published

1. **Triage, in private.** The report stays in its GitHub security
   advisory draft. We confirm it, rate its severity (CVSS), list the
   affected crates and versions, and ask GitHub for a CVE from the draft
   when one is warranted.
2. **Fix, in private.** The fix and a regression test go on a branch of the
   advisory's temporary private fork, never on a public branch or pull
   request. It is reviewed there, with the reporter when they want to,
   and backported to every supported line in the table above.
3. **Release.** On the agreed date, the fix is merged and a patch release of
   each supported line (for example 0.11.3 and 0.10.6) is published to
   crates.io, all crates in lockstep. The release notes link the advisory.
4. **Advisory.** The GitHub security advisory is published with the
   affected and patched versions and the credit. The same day we open a
   pull request to [RustSec](https://github.com/rustsec/advisory-db) so
   that `cargo audit` and `cargo deny` warn users; a crate that is no
   longer maintained gets an "unmaintained" advisory there too.
5. **Yank, if needed.** For a severe issue, the affected versions are
   yanked from crates.io once the patch releases are out.

A vulnerability in a dependency (h2, rustls, compio, ...) is reported to
that project. When it affects grpc-compio's defaults, we release a patch
that requires the fixed version and say so in the release notes; we
publish our own advisory only when grpc-compio's use of the dependency is
what makes it exploitable.
