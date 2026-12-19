# Third-party code

grpc-compio is licensed under Apache-2.0. Some files are adapted from other projects. Each such file keeps its original copyright header and names its source in a comment, and is listed below.

## tonic (MIT)

Source: https://github.com/grpc/grpc-rust (tonic 0.14.11)

### Adapted files

- `grpc-compio/src/extensions.rs` (from `src/extensions.rs`)
- `grpc-compio/src/metadata/{mod,encoding,key,map,value}.rs` (from `src/metadata/`)
- `grpc-compio/src/request.rs` (from `src/request.rs`)
- `grpc-compio/src/response.rs` (from `src/response.rs`)
- `grpc-compio/src/status.rs` (from `src/status.rs`)
- `grpc-compio/src/util.rs` (from `src/util.rs`)
- `grpc-compio/src/macros.rs` (from `src/macros.rs`)

### Adapted from tonic-build 0.14.11 and tonic-prost-build 0.14.11

- `grpc-compio-build/src/lib.rs` (from tonic-build `src/lib.rs`)
- `grpc-compio-build/src/code_gen.rs` (from tonic-build `src/code_gen.rs`)
- `grpc-compio-build/src/server.rs` (from tonic-build `src/server.rs`)
- `grpc-compio-build/src/client.rs` (from tonic-build `src/client.rs`)
- `grpc-compio-build/src/builder.rs` (from tonic-prost-build `src/lib.rs`)
- `grpc-compio-build/src/builder/tests.rs` (from tonic-prost-build `src/tests.rs`)
- `grpc-compio/src/codec/{mod,buffer,compression}.rs` (from `src/codec/`)
- `grpc-compio/src/codec/prost.rs` (from tonic-prost 0.14.11 `src/codec.rs`)

### Adapted from tonic-health 0.14.11

- `grpc-compio-health/src/lib.rs` (from `src/lib.rs`)
- `grpc-compio-health/src/server.rs` (from `src/server.rs`, with its tests)

### Adapted from tonic-reflection 0.14.11

- `grpc-compio-reflection/src/lib.rs` (from `src/lib.rs`)
- `grpc-compio-reflection/src/server/mod.rs` (from `src/server/mod.rs`)
- `grpc-compio-reflection/src/server/version.rs` (from `src/server/v1.rs` and `src/server/v1alpha.rs`)
- `grpc-compio-reflection/tests/server.rs` (from `tests/server.rs` and `tests/versions.rs`)

### License

```
Copyright 2019 gRPC authors.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
```

## grpc-rust, the `grpc` crate (MIT)

Source: https://github.com/grpc/grpc-rust (`grpc/src/client/load_balancing/`, at b3b7fa6e)

### Ported tests

- `grpc-compio/src/client/balance/pick_first.rs` tests (from `pick_first.rs`)
- `grpc-compio/src/client/balance/round_robin.rs` tests (from `round_robin.rs`)

### License

```
Copyright 2025 gRPC authors.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to
deal in the Software without restriction, including without limitation the
rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
sell copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
IN THE SOFTWARE.
```
## gRPC protos (Apache-2.0)

Source: https://github.com/grpc/grpc-proto at `a0515b76877ff1298b0f430198043705a216541d`

Copyright The gRPC Authors. Licensed under the Apache License, Version 2.0, the same license as this repository (see `LICENSE`). Copied unchanged, with their license headers:

- `grpc-compio-health/proto/grpc/health/v1/health.proto`
- `grpc-compio-reflection/proto/grpc/reflection/v1/reflection.proto`
- `grpc-compio-reflection/proto/grpc/reflection/v1alpha/reflection.proto`

## Oxia (Apache-2.0)

Source: https://github.com/oxia-db/oxia, `crates/oxia-common/src/rpc/`

Copyright 2026 The Oxia Authors. Licensed under the Apache License, Version 2.0, the same license as this repository (see `LICENSE`).

### Adapted files

- `grpc-compio/src/codec/framing.rs` (from `rpc/grpc.rs`: framing and `MessageDeframer`)
- `grpc-compio/src/timeout.rs` (from `rpc/grpc.rs`: `grpc-timeout`)
- `grpc-compio/src/rt/real.rs` (the TCP I/O shim, from `rpc/tcp.rs`)
- `grpc-compio/src/server/head.rs` and `server/head/tests.rs` (from `rpc/grpc_server/head.rs` and its tests)
- `grpc-compio/src/server/call.rs` (from `rpc/grpc_server.rs`)
- `grpc-compio/src/transport/server.rs` (from `rpc/grpc_server.rs` and `rpc/grpc_server/listener.rs`)
- `grpc-compio/src/transport/shutdown.rs` (from `rpc/grpc_server/listener.rs`)
- `grpc-compio/src/transport/tls.rs` (`TlsIo`, ALPN checks and the TLS handshake with its timeout, from `rpc/tcp.rs`, `rpc/connection.rs` and `rpc/grpc_server/listener.rs`)

## gRPC examples (Apache-2.0)

Source: https://github.com/grpc/grpc (`examples/protos/`) and https://github.com/grpc/grpc-go (`examples/route_guide/testdata/route_guide_db.json`)

Copyright 2015 gRPC authors. Licensed under the Apache License, Version 2.0, the same license as this repository (see `LICENSE`).

### Adapted files

- `examples/proto/helloworld/helloworld.proto` (from `helloworld.proto`)
- `examples/proto/routeguide/route_guide.proto` (from `route_guide.proto`)
- `examples/src/routeguide/data.rs` (a few entries of `route_guide_db.json`)
