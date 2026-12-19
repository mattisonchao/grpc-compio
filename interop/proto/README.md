# gRPC interop protos

The service and messages of gRPC's cross-implementation interop tests, for
grpc-compio's interop client and server (see [../README.md](../README.md)).

| File | Upstream path |
| --- | --- |
| `grpc/testing/test.proto` | `src/proto/grpc/testing/test.proto` |
| `grpc/testing/messages.proto` | `src/proto/grpc/testing/messages.proto` |
| `grpc/testing/empty.proto` | `src/proto/grpc/testing/empty.proto` |

- Source: [grpc/grpc](https://github.com/grpc/grpc), tag `v1.86.1`
  (commit `a06dd0e97b42bebc077fb49c369bffe8308c578e`), the same version as
  `GRPC_CPP_VERSION` in `../versions.env`.
- License: Apache License 2.0, Copyright gRPC authors. Each file keeps its
  original license header.
- One change: the two `import` lines in `test.proto` were rewritten from
  `src/proto/grpc/testing/...` to `grpc/testing/...`, so this directory is
  the include root (`-I interop/proto`). That is the layout
  [grpc/grpc-proto](https://github.com/grpc/grpc-proto) and grpc-go use. No
  other line differs from upstream.

To update, bump `GRPC_CPP_VERSION`, then run
`scripts/interop/update-protos.sh`, which downloads the three files at that tag
and reapplies the import rewrite.
