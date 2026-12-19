# Vendored protos

These `.proto` files are copied unchanged, keeping their import paths, from:

| Directory | Repository | Commit |
|---|---|---|
| `envoy/` | [envoyproxy/data-plane-api](https://github.com/envoyproxy/data-plane-api) | `4a59c801dd8b58becab33b6530717745ca23e4d1` |
| `xds/`, `udpa/` | [cncf/xds](https://github.com/cncf/xds) | `4d933fe32d2f72a919861d907d11184ca90a9b37` |
| `validate/` | [bufbuild/protoc-gen-validate](https://github.com/bufbuild/protoc-gen-validate) | `3b9f21bb5c827b2984018bbe2a2cb32c14b0f6d9` |
| `buf/validate/` | [bufbuild/protovalidate](https://github.com/bufbuild/protovalidate) | `e2ee03ed5d6c691984e0518eb4cbe711341e7a2d` |
| `grpc/lookup/` | [grpc/grpc-proto](https://github.com/grpc/grpc-proto) | `a0515b76877ff1298b0f430198043705a216541d` |
| `google/rpc/`, `google/api/` | [googleapis/googleapis](https://github.com/googleapis/googleapis) | `859abb04234d49f3a0f9ce5bf0652fcda1015097` |

All of them are licensed under Apache-2.0. Only the files that the xDS
resources the crate decodes need, directly or through imports, are included.
