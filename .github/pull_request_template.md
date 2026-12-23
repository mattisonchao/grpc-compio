<!-- What changed and why. Link the issue: "Fixes #N" or "Refs #N". -->

## Checklist

- [ ] One topic; small commits, each signed off (`git commit -s`)
- [ ] `just ci-lite` passes, and the tests of what I touched (`just check` runs everything)
- [ ] New or changed behaviour is tested on real compio, and with a sim e2e scenario (`tests/sim-e2e`) when it involves faults, restarts or time
- [ ] Public API changes: `just api-snapshot` run and `api/` updated (or no public API change)
- [ ] Breaking change: the Upgrading line for the next CHANGELOG entry is below (or nothing breaks)
- [ ] Labels: `ci:macos` if it touches platform code, `benchmark` if it may change performance

The required checks are `lint-result`, `unit-result` and `integration-result`
([CONTRIBUTING.md](https://github.com/mattisonchao/grpc-compio/blob/main/CONTRIBUTING.md#pull-requests)).

Release-note line, for the CHANGELOG:

> 
