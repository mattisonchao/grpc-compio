# Cargo features

## grpc-compio

| Feature | Default | Enables |
|---|---|---|
| `client` | yes | The client: `grpc_compio::client` (`Channel`, `Endpoint`, `Grpc`, resolvers, load balancing) and generated clients |
| `server` | yes | The server: `grpc_compio::server` (`Server`, `Listener`, ...), slot routing and generated servers |
| `prost` | yes | The protobuf codec on prost (`grpc_compio::codec::ProstCodec`), which generated code uses |
| `io-uring` | yes | compio's io_uring driver (Linux) |
| `polling` | yes | compio's polling driver: the fallback where io_uring is unavailable, and the driver on macOS (kqueue) |
| `tls` | no | TLS and mutual TLS on rustls (ring provider), ALPN `h2`: `ServerTlsConfig`, `ClientTlsConfig`, `Identity`, `Certificate`, `Request::peer_certs`. See [tls](../tls/SKILL.md) |
| `tls-webpki-roots` | no | Mozilla's root certificates bundled into the binary (`webpki-roots`): `ClientTlsConfig::with_webpki_roots`, and the last fallback of the default roots, for hosts without an OS trust store. Turns on `tls`. See [tls](../tls/SKILL.md#trust-roots) |
| `tls-aws-lc` | no | TLS on rustls's aws-lc-rs provider instead of ring: post-quantum hybrid key exchange (X25519MLKEM768, gRFC A120) first, and FIPS with rustls's `fips` feature. Needs a C compiler to build. Turns on `tls`. See [tls](../tls/SKILL.md#crypto-provider-ring-or-aws-lc-rs) |
| `gzip` | no | gzip message compression (`CompressionEncoding::Gzip`) |
| `deflate` | no | deflate (zlib format) message compression (`CompressionEncoding::Deflate`) |
| `zstd` | no | Zstandard message compression (`CompressionEncoding::Zstd`). See [compression](../compression/SKILL.md) |
| `http3` | no | HTTP/3 over QUIC (gRFC G2), ALPN `h3`: `Server::http3`, `Endpoint::http3`. Turns on `tls`. See [transports](../transports/SKILL.md) |
| `http1` | no | HTTP/1.1 on the server, served by hyper (its `server` and `http1` features only): `HttpServer`, plain HTTP services beside gRPC (see [http-server](../http-server/SKILL.md)), and `Server::accept_http1` for requests an `HttpAdapter` translates (grpc-web; see [grpc-web](../grpc-web/SKILL.md)) |

With both `io-uring` and `polling` on Linux, compio uses io_uring and falls back to polling where io_uring is unavailable.

### Client-only and server-only builds

`client` and `server` are both on by default. With only `client`, no server code compiles; with only `server`, no client code compiles. The shared types always compile: `Status` and `Code`, metadata, the codec, `Request` and `Response`, and the runtime (`rt`).

```toml
# A server only, on io_uring with the polling fallback:
grpc-compio = { version = "0.13", default-features = false, features = ["server", "prost", "io-uring", "polling"] }
```

Keep `prost` while generated code uses the default `ProstCodec` (`grpc-compio-build`'s `codec_path` swaps it), and at least one compio driver.

### The simulator

`--cfg compio_sim` is a compiler flag, not a cargo feature: set it with `RUSTFLAGS` (and `RUSTDOCFLAGS`) to run on compio-sim. It also switches compio to the `compio-dst` crates. See [testing](../testing/SKILL.md).

## Other crates

| Crate | Features |
|---|---|
| `grpc-compio-build` | None. Generates clients and servers with prost, using a vendored `protoc` |
| `grpc-compio-health` | None. Depends on `grpc-compio` with its default features |
| `grpc-compio-reflection` | None. Depends on `grpc-compio` with its default features |
| `grpc-compio-otel` | None. Depends on `grpc-compio` without default features, and on `opentelemetry` with `metrics`. Not on crates.io yet; see [tracing](../tracing/SKILL.md) |

Because the health and reflection crates turn on `grpc-compio`'s default features, using them brings `client`, `server`, `prost`, `io-uring` and `polling` back in.
