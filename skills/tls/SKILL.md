---
name: tls
description: Serve and call over TLS and mutual TLS with rustls, choose the client's trust roots (default, OS, bundled Mozilla roots), log TLS keys for debugging, and read the client's certificates in a handler. Use when securing a grpc-compio server or client.
---

# TLS and mutual TLS

TLS is the opt-in `tls` cargo feature: rustls with the ring provider, TLS 1.2 and 1.3. `tls-aws-lc` uses aws-lc-rs instead, for post-quantum key exchange and FIPS (see [crypto provider](#crypto-provider-ring-or-aws-lc-rs)).

```toml
grpc-compio = { version = "0.8", features = ["tls"] }
```

Add `tls-webpki-roots` to bundle Mozilla's root certificates (see [trust roots](#trust-roots)).

The types live in `grpc_compio::transport`:

| Type | What it holds |
|---|---|
| `Certificate` | One or more PEM certificates: a chain, or a set of CA roots |
| `Identity` | A PEM certificate chain (leaf first) and its private key (PKCS#8, PKCS#1 or SEC1) |
| `ServerTlsConfig` | The server's identity, and optionally a client CA for mutual TLS; or a rustls `ServerConfig` of your own (`from_rustls`) |
| `ClientTlsConfig` | The roots the client trusts (by default gRPC's [default roots](#trust-roots)), the server name, and optionally a client identity; or a rustls `ClientConfig` of your own (`from_rustls`) |
| `CertificateDer` | One DER certificate, as handlers get the client's chain |

## The handshake

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: ClientHello, ALPN h2, SNI domain_name
    S->>C: ServerHello, ALPN h2, server certificate
    Note over S: with client_ca_root, the server asks for a certificate
    C->>S: client certificate, mTLS only
    Note over C,S: either side refuses a peer that did not pick h2
    C->>S: HTTP/2 preface, then gRPC calls
```

Both sides offer ALPN `h2` (only `h2`, unless a [rustls config of your own](#a-rustls-config-of-your-own) lists more) and refuse a peer that doesn't select it, as grpc-go does. HTTP/3 uses the same configs with ALPN `h3` instead (see [transports](../transports/SKILL.md)).

Behind a load balancer that ends TLS without ALPN, `ClientTlsConfig::assume_http2(true)` (tonic's option) lets the client treat a handshake where the server selected no protocol as HTTP/2. It still offers `h2`, and a server that selects another protocol is still refused.

## Server

```rust
use grpc_compio::server::Server;
use grpc_compio::transport::{Certificate, Identity, ServerTlsConfig};

let tls = ServerTlsConfig::new()
    .identity(Identity::from_pem(std::fs::read("server.pem")?, std::fs::read("server.key")?));

Server::builder()
    .tls_config(tls)?
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve("[::]:50051".parse()?)
    .await?;
```

- `identity` is required; `Server::tls_config` returns `Error::Tls` if it is missing or a PEM doesn't parse.
- `timeout(d)` sets how long a client has to finish the handshake. Default 10 s. A failed or slow handshake closes that connection only.
- TLS applies to every listener the server serves: TCP, Unix sockets and in-process.

## Mutual TLS

```rust
let tls = ServerTlsConfig::new()
    .identity(identity)
    .client_ca_root(Certificate::from_pem(std::fs::read("client-ca.pem")?));
```

- With `client_ca_root`, the server asks for a client certificate and verifies it against that CA. A client without one is refused.
- `.client_auth_optional(true)` also lets in clients that send no certificate; one that sends a certificate must still pass.

Handlers read the verified chain, leaf first, with `Request::peer_certs`:

```rust
async fn say_hello(&self, request: Request<HelloRequest>) -> Result<Response<HelloReply>, Status> {
    let Some(chain) = request.peer_certs() else {
        return Err(Status::unauthenticated("a client certificate is required"));
    };
    let leaf: &grpc_compio::transport::CertificateDer<'static> = &chain[0];
    // Parse `leaf` with an X.509 crate to read its subject or SANs.
    let message = format!("Hello, holder of a {}-byte certificate", leaf.len());
    Ok(Response::new(HelloReply { message }))
}
```

`peer_certs()` is `None` on plaintext connections and when the client sent no certificate. The raw `grpc_compio::server::Call` has the same `peer_certs()`. On the client, `Response::peer_certs()` (and `ClientStream::peer_certs()`) gives the chain the server presented: see the [client skill](../client/SKILL.md#which-server-answered).

## Client

```rust
use grpc_compio::client::Endpoint;
use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity};

let tls = ClientTlsConfig::new()
    .ca_certificate(Certificate::from_pem(std::fs::read("ca.pem")?))
    .domain_name("example.com")
    .identity(Identity::from_pem(client_cert, client_key)); // only for mutual TLS

let channel = Endpoint::from_static("https://example.com:50051")
    .tls_config(tls)?
    .connect()
    .await?;
let client = GreeterClient::new(channel);
```

- `ca_certificate` trusts a CA; call it again to trust more. A client given no roots at all trusts gRPC's [default roots](#trust-roots).
- `domain_name` is checked against the server's certificate and sent as SNI. Default: the endpoint's host.
- An `https` endpoint needs `tls_config`; without one, calls fail `UNAVAILABLE`. An `http` endpoint with `tls_config` also uses TLS. With TLS the default port is 443.
- A failed handshake (untrusted CA, wrong name, no `h2`) fails calls with `UNAVAILABLE` ("authentication handshake failed").

## Trust roots

```mermaid
flowchart TD
    A{Roots given? ca_certificate, native_roots,<br/>with_webpki_roots, a provider's roots} -->|yes| B[Exactly those]
    A -->|no| C{default_roots}
    C -->|false| X[tls_config fails: Error::Tls]
    C -->|true, the default| D{GRPC_DEFAULT_SSL_ROOTS_FILE_PATH<br/>names a PEM file with certificates?}
    D -->|yes| E[That file]
    D -->|no| F{The OS trust store has certificates,<br/>and GRPC_NOT_USE_SYSTEM_SSL_ROOTS isn't true?}
    F -->|yes| G[The OS trust store]
    F -->|no| H{tls-webpki-roots feature?}
    H -->|yes| I[Bundled Mozilla roots]
    H -->|no| X
```

| Method | Trusts |
|---|---|
| `ca_certificate(ca)` | The CAs in `ca`. Call again for more |
| `with_native_roots()` | The operating system's trust store, loaded once per process |
| `with_webpki_roots()` | Mozilla's roots, bundled into the binary (`tls-webpki-roots` feature): for minimal containers without an OS trust store. As current as the `webpki-roots` crate you built with |
| `with_enabled_roots()` | Every set above this build has: the OS trust store, and Mozilla's with `tls-webpki-roots` (tonic's name) |
| `certificate_provider(p)` | The roots in the provider's material, which can change at runtime |
| `default_roots(false)` | Nothing it isn't given: a client with no roots fails to build instead of falling back to public CAs |

The given roots add up: `ca_certificate(ca).with_native_roots()` trusts both. Given any, the default roots are not used, as in gRPC C++.

Given none, the client trusts gRPC's default roots, chosen once per process (the first time a config needs them) as gRPC C++ chooses them: the PEM file named by `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` (one that can't be read or has no certificate is skipped with a warning), else the OS trust store (unless `GRPC_NOT_USE_SYSTEM_SSL_ROOTS` is `true`), else the bundled Mozilla roots with `tls-webpki-roots`. With none of them, `tls_config` fails with `Error::Tls` saying what it tried.

```rust
// Public CAs: the OS trust store, or Mozilla's roots on a host without one.
let tls = ClientTlsConfig::new();

// Only the provider's CA, never a public one, even while it has no roots.
let tls = ClientTlsConfig::new()
    .certificate_provider(provider)
    .default_roots(false);
```

Before 0.7, a client given no roots failed to build ("a client needs a CA certificate"). It now trusts the default roots; `default_roots(false)` keeps the old behavior.

## Revocation (CRLs)

Both sides can check the peer's chain against certificate revocation lists (gRFC A69), through a `CrlProvider`, as gRPC C++'s `set_crl_provider`:

```rust
use std::sync::Arc;
use std::time::Duration;
use grpc_compio::transport::{DirectoryCrlProvider, StaticCrlProvider, ServerTlsConfig};

// Fixed CRLs, read once (PEM, several per file, or DER).
let fixed = StaticCrlProvider::from_files(["/etc/tls/ca.crl"])?;
// Every file in a directory, reread at most once a minute (the default).
let reloading = DirectoryCrlProvider::builder("/etc/tls/crls")
    .refresh_interval(Duration::from_secs(60))
    .on_reload_error(|e| eprintln!("CRL reload: {e}"))
    .build()?;                        // the first read must succeed
let tls = ServerTlsConfig::new()
    .identity(identity)
    .client_ca_root(ca)
    .crl_provider(Arc::new(reloading));
```

- The whole chain is checked, not only the leaf. A revoked certificate fails the handshake (`UNAVAILABLE` on the client).
- **Fail open:** a certificate whose issuer has no CRL passes, as A69 and gRPC C++ do. There is no option to fail closed. A CRL past its next update is still used.
- A directory keeps one CRL per issuer. A reread with errors (a half-written file) reports each to `on_reload_error` (a log warning by default), updates the issuers it could read and keeps the others, as C++ does. The directory is reread on the handshake path: no thread.
- New connections use new CRLs; open connections aren't checked again.
- `ClientTlsConfig::crl_provider` checks the server the same way.

## SPIFFE bundle maps

`spiffe_bundle_map(map)` verifies the peer by its SPIFFE ID (gRFC A87): the peer's leaf must carry exactly one URI SAN, a `spiffe://` ID, and its chain is verified against the bundle of that ID's trust domain only. The map replaces every other root (`client_ca_root`, `ca_certificate`, the default roots).

```rust
use grpc_compio::transport::{SpiffeBundleMap, ServerTlsConfig};

let map = SpiffeBundleMap::from_file("/run/spire/bundle.json")?; // {"trust_domains": {td: JWK set}}
let tls = ServerTlsConfig::new().identity(identity).spiffe_bundle_map(map);
```

- A peer of a trust domain the map doesn't have, or with zero or several URI SANs, is refused. Only `"use": "x509-svid"` keys are read.
- On the client, the host name is still checked, as in C++. An SVID usually carries only its SPIFFE ID: add a `server_name_check(SanMatchers::new([StringMatch::exact("spiffe://td/service")]))`.
- To reload it, put it in the provider's material: `PemFileWatcher::builder().spiffe_bundle_map(path)`, or `KeyMaterial::with_spiffe_bundle_map` in a `CertificateStore`. A provider's map replaces the config's.
- CRLs apply on top of a bundle map.

## A key outside the process (HSM)

When the private key can't leave an HSM or a key service, give the identity a `PrivateKeySigner` instead of a PEM key (gRFC A107; gRPC C++'s `PrivateKeySigner`). It works wherever a PEM identity does: `ServerTlsConfig::identity`, `ClientTlsConfig::identity` and `KeyMaterial`.

```rust
use std::sync::Arc;
use grpc_compio::transport::{Identity, PrivateKeySigner, PrivateKeySignerError, SignatureAlgorithm};

#[derive(Debug)]
struct Hsm { /* a handle to the key */ }

impl PrivateKeySigner for Hsm {
    fn sign(&self, data: &[u8], algorithm: SignatureAlgorithm) -> Result<Vec<u8>, PrivateKeySignerError> {
        // Sign `data` (the handshake transcript, not a digest) with `algorithm`.
        todo!()
    }
    fn algorithms(&self) -> &[SignatureAlgorithm] {
        &[SignatureAlgorithm::EcdsaSecp256r1Sha256] // preferred first, never empty
    }
}

let identity = Identity::from_signer(std::fs::read("server.pem")?, Arc::new(Hsm { /* ... */ }));
```

- The handshake uses the first of `algorithms()` that the peer offers; nothing in common fails it. An empty list or a bad certificate fails `tls_config` up front.
- **`sign` blocks the core.** rustls asks for the signature synchronously, so it runs on the thread of the core that owns the connection (C++'s signer is asynchronous). Keep it fast.
- The key can't be checked against the certificate up front, as a PEM key is: a mismatch fails the handshake at the peer. A `sign` error fails the handshake, and the call sees `Unavailable`.

## Crypto provider: ring or aws-lc-rs

`tls` uses rustls's ring provider. The `tls-aws-lc` feature (tonic's name) switches every config grpc-compio builds to rustls's aws-lc-rs provider instead:

```toml
grpc-compio = { version = "0.9", features = ["tls-aws-lc"] }
```

- **Post-quantum key exchange (gRFC A120).** aws-lc-rs offers the hybrid X25519MLKEM768 first, so two `tls-aws-lc` peers (or a peer like gRPC C++ on BoringSSL) negotiate it with no settings. ring has no post-quantum group; a ring peer and an aws-lc-rs peer settle on a classical group.
- **FIPS.** Add rustls's `fips` feature in your own manifest, `rustls = { version = "0.23", features = ["fips"] }`. Cargo unifies it, so aws-lc-rs builds its FIPS module (aws-lc-fips-sys) and rustls offers only FIPS-approved key exchange groups. The FIPS build needs CMake and Go besides a C compiler.
- **Building.** aws-lc-rs compiles aws-lc from C source: a C compiler is enough on Linux (x86_64, arm64) and macOS; CMake is needed only for FIPS and some other targets. `tls` alone needs no C toolchain.
- `from_rustls` configs keep the provider they were built with; the feature doesn't change them.

## Key logging for debugging

To read gRPC traffic in Wireshark, log the TLS session secrets in the NSS key log format and point Wireshark's TLS "(Pre)-Master-Secret log filename" setting at the file:

```rust
// The file SSLKEYLOGFILE names, if it is set when the config is built.
let client = ClientTlsConfig::new().ca_certificate(ca).use_key_log();
// Or a file of your choosing.
let server = ServerTlsConfig::new().identity(identity).key_log_path("/tmp/grpc-keys.log");
```

- Off by default. `SSLKEYLOGFILE` alone does nothing: a config logs only with `use_key_log()` or `key_log_path(path)`.
- Both sides, HTTP/2 and HTTP/3 (QUIC uses the same rustls configs). With `from_rustls`, the key log is set on grpc-compio's copy of your config.
- The file is appended to, and created readable by its owner only. A `key_log_path` that can't be opened makes `tls_config` fail; an `SSLKEYLOGFILE` that can't be opened is skipped with a warning.

> **Security:** anyone who can read the key log can decrypt every connection it covers. Turn it on only while debugging, never in production, and delete the file afterwards.

## A rustls config of your own

When the settings above can't say what you need (a TLS version range, cipher suites picked by ID, a certificate resolver that loads the key pair on each handshake, your own verifier, a client that skips verification in tests), build the rustls config yourself and hand it over. Use the rustls grpc-compio re-exports, so the versions match:

```rust
use std::sync::Arc;
use grpc_compio::transport::rustls;
use grpc_compio::transport::{ClientTlsConfig, ServerTlsConfig};

#[allow(deprecated)] // ring, the provider of `tls` (aws-lc-rs under `tls-aws-lc`)
let provider = Arc::new(rustls::crypto::ring::default_provider());

// Server: TLS 1.3 only, mutual TLS, the key pair from a resolver.
let server = rustls::ServerConfig::builder_with_provider(provider.clone())
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_client_cert_verifier(client_verifier)
    .with_cert_resolver(Arc::new(my_resolver)); // impl rustls::server::ResolvesServerCert
let tls = ServerTlsConfig::from_rustls(Arc::new(server));

// Client: its own roots and client certificate.
let client = rustls::ClientConfig::builder_with_provider(provider)
    .with_protocol_versions(&[&rustls::version::TLS12, &rustls::version::TLS13])?
    .with_root_certificates(roots)
    .with_client_auth_cert(chain, key)?;
let tls = ClientTlsConfig::from_rustls(Arc::new(client)).domain_name("example.com");
```

- grpc-compio uses a copy of the config with only its ALPN list changed: `h2` (`h3` for HTTP/3) first, then the protocols the config already had. Everything else (versions, suites, resolver, verifiers, session settings) is yours. The handshake must still settle on `h2`/`h3`, or the peer is refused.
- `peer_certs()` on both sides, `auth_info()` (TLS, privacy and integrity) and call credentials that need a secure channel work as with the other settings.
- On the server, `handshake_timeout` still applies. `from_rustls` replaces `identity`, `client_ca_root`, `client_auth_optional`, `certificate_provider`, `crl_provider` and `spiffe_bundle_map`; on the client, `ca_certificate`, `with_native_roots`, `with_enabled_roots`, `with_webpki_roots`, `default_roots`, `identity`, `certificate_provider`, `server_name_check`, `crl_provider` and `spiffe_bundle_map`. Setting both kinds makes `tls_config` fail. Key logging still applies on both sides. `domain_name` is still the SNI and the name your verifier checks.
- A resolver is called on every handshake, so it can re-read the key pair from disk each time: new connections pick up rotated certificates, and open ones keep theirs.

## Testing

rustls works on bytes, so TLS also runs on compio-sim (see [testing](../testing/SKILL.md)). grpc-compio's own tests generate throwaway CAs with `rcgen`; see `crates/grpc-compio/tests/transport/tls.rs`.

API: [`ServerTlsConfig`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.ServerTlsConfig.html), [`ClientTlsConfig`](https://docs.rs/grpc-compio/latest/grpc_compio/transport/struct.ClientTlsConfig.html).
