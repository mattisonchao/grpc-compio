<!-- What changed and why. Link the issue it fixes, if any. -->

## Checklist

- [ ] `just check` passes (fmt, clippy, tests and docs on compio and the simulator)
- [ ] New or changed behaviour is tested on both runtimes: compio and the deterministic simulator (`grpc_compio::rt::test`)
- [ ] Public API changes: `just api-snapshot` run and `api/` updated (or no public API change)
- [ ] Release-note line, for the GitHub release:

> 
