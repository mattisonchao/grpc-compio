# Milestones 0–1: workspace and core types — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A building workspace with CI, plus grpc-compio's core types (`MetadataMap`, `Status`/`Code`, `Request`/`Response`/`Extensions`), forked from tonic 0.14.11 without `Send`, tower, hyper or tokio.

**Architecture:** A Cargo workspace (`grpc-compio`, `grpc-compio-build`, `grpc-compio-sim`). The core types are copied from tonic 0.14.11 and trimmed. Each forked file keeps tonic's copyright header and a line naming its source. Nothing in this plan does I/O.

**Tech Stack:** Rust 2024 edition, MSRV 1.88, `http` 1, `bytes` 1, `base64` 0.22, `percent-encoding` 2, `tracing` 0.1, `futures-core` 0.3.

**Spec:** `DESIGN.md` (sections 3, 4, 13, 16) and `API.md` ("Core types").

## Global Constraints

- MSRV 1.88, edition 2024, stable Rust only.
- Commits: `git commit -s`, authored by the repo's configured git identity. No Co-Authored-By or "Generated with" lines. Never change git config.
- Every PR passes `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`, `cargo test --workspace`, on Linux and macOS.
- Forked file header: tonic's MIT copyright block unchanged, then `// Adapted from tonic 0.14.11 src/<path> for grpc-compio.` The file is also listed in `THIRD-PARTY.md`.
- No `Send`/`Sync` bounds, `tower`, `hyper`, `tokio`, `tokio-stream` or `tokio-util` in `grpc-compio`'s dependencies or public API.
- Tonic source: `~/.cargo/registry/src/*/tonic-0.14.11/src/` (or `cargo download tonic@0.14.11`).
- Toolchain: `export PATH=$HOME/.rustup/toolchains/stable-aarch64-unknown-linux-gnu/bin:$HOME/.cargo/bin:$PATH`.

## Review Focus

1. **Binary metadata padding:** a `-bin` value sent unpadded (`AQI`) and padded (`AQI=`) both decode to `[1, 2]`. The gRPC spec requires accepting both. → Task 2, `bin_value_accepts_padded_and_unpadded`.
2. **Reserved headers can't be smuggled:** a user inserts `grpc-status`, `grpc-message`, `grpc-message-type`, `content-type` or `te` into a `MetadataMap`. `into_sanitized_headers()` drops them, keeps `grpc-timeout` (which `set_timeout` writes through metadata, as in tonic) and keeps user keys. → Task 2, `sanitize_drops_reserved_headers`.
3. **Status message encoding:** `"héllo\n100%"` round-trips through `grpc-message` percent-encoding, and a malformed sequence (`"%zz"`) decodes leniently to `"%zz"` instead of failing. → Task 3, `message_percent_round_trip` and `message_bad_percent_is_lenient`.
4. **Unknown or garbage `grpc-status`:** `grpc-status: 99` or `grpc-status: abc` gives `Code::Unknown`, not a panic or an error. → Task 3, `unknown_status_code_maps_to_unknown`.
5. **No `Send` creeps in:** a `Request<Rc<u8>>` and a `Status` built on the current thread work without `Send`, and none of the public types is required to be `Send`. → Task 4, `request_holds_non_send_message`.

---

### Task 1: Workspace, CI and third-party notices (milestone 0)

**Files:**
- Create: `Cargo.toml`, `rust-toolchain.toml` (not pinned, `channel = "stable"` with `rustfmt` and `clippy`), `.gitignore`, `THIRD-PARTY.md`, `CHANGELOG.md`
- Create: `grpc-compio/Cargo.toml`, `grpc-compio/src/lib.rs`
- Create: `grpc-compio-build/Cargo.toml`, `grpc-compio-build/src/lib.rs`
- Create: `grpc-compio-sim/Cargo.toml` (`publish = false`), `grpc-compio-sim/src/lib.rs`
- Create: `.github/workflows/ci.yml`

**Interfaces:**
- Produces: workspace members `grpc-compio`, `grpc-compio-build`, `grpc-compio-sim`, and `[workspace.package]` with `edition = "2024"`, `rust-version = "1.88"`, `license = "Apache-2.0"`, `repository = "https://github.com/mattisonchao/grpc-compio"`. `[workspace.dependencies]`: `http = "1"`, `bytes = "1"`, `base64 = "0.22"`, `percent-encoding = "2"`, `tracing = "0.1"`, `futures-core = "0.3"`.

- [ ] **Step 1:** Write `grpc-compio/src/lib.rs` with crate docs (one paragraph from README), `#![deny(missing_docs)]`, `#![forbid(unsafe_code)]`, and a doc test `assert!(true)` so `cargo test` exercises doc tests from the start.
- [ ] **Step 2:** Run `cargo build --workspace && cargo test --workspace`. Expected: both succeed, 1 doc test passes.
- [ ] **Step 3:** Write `ci.yml`. Jobs:
  - `check`, a matrix over `ubuntu-latest` and `macos-latest`: fmt, clippy, doc, test (the commands in Global Constraints),
  - `msrv`, on `ubuntu-latest`: toolchain `1.88`, `cargo check --workspace --all-targets`.

  Triggers: `pull_request` and pushes to `main`.
- [ ] **Step 4:** Write `THIRD-PARTY.md`:
  - a "tonic (MIT)" section with the full MIT text and `Copyright 2019 gRPC authors`, and an empty "Adapted files" list,
  - an "Oxia (Apache-2.0)" section with `Copyright 2026 The Oxia Authors` and an empty file list.
- [ ] **Step 5:** Run the four Global Constraints commands locally. Expected: all pass.
- [ ] **Step 6:** Commit: `git add -A && git commit -s -m "build: workspace, CI and third-party notices"`. Open draft PR 1.

### Task 2: Metadata (fork of tonic `metadata/*`)

**Files:**
- Create: `grpc-compio/src/metadata/{mod,encoding,key,map,value}.rs` from tonic's files of the same names
- Modify: `grpc-compio/src/lib.rs` (`pub mod metadata;`), `grpc-compio/Cargo.toml` (`http`, `bytes`, `base64`), `THIRD-PARTY.md` (list the 5 files)
- Test: the tests inside the forked files (kept), plus `grpc-compio/tests/metadata.rs`

**Interfaces:**
- Produces: everything `tonic::metadata` exports (`MetadataMap`, `MetadataKey`, `MetadataValue`, `Ascii`, `Binary`, `AsciiMetadataKey`, `BinaryMetadataKey`, `AsciiMetadataValue`, `BinaryMetadataValue`, `KeyAndValueRef`, `KeyAndMutValueRef`, `Entry`, `Iter`, `errors::*`, …), with the same signatures. It also produces, at crate level:
  - `pub(crate) const GRPC_CONTENT_TYPE: HeaderValue`,
  - `pub(crate) const GRPC_TIMEOUT_HEADER: &str`,
  - `MetadataMap::into_sanitized_headers(self) -> http::HeaderMap`,
  - `MetadataMap::from_headers(http::HeaderMap) -> MetadataMap`,
  - `MetadataMap::into_headers(self) -> http::HeaderMap`.

- [ ] **Step 1: Write the failing tests** in `grpc-compio/tests/metadata.rs`:

```rust
use grpc_compio::metadata::{MetadataMap, MetadataValue, BinaryMetadataValue};

#[test]
fn bin_value_accepts_padded_and_unpadded() {
    for raw in ["AQI", "AQI="] {
        let mut h = http::HeaderMap::new();
        h.insert("x-bin", raw.parse().unwrap());
        let m = MetadataMap::from_headers(h);
        assert_eq!(m.get_bin("x-bin").unwrap().to_bytes().unwrap().as_ref(), &[1u8, 2]);
    }
}

#[test]
fn sanitize_drops_reserved_headers() {
    let mut m = MetadataMap::new();
    // tonic's GRPC_RESERVED_HEADERS. grpc-timeout is deliberately not in it:
    // Request::set_timeout writes it through metadata.
    for k in ["te", "content-type", "grpc-message", "grpc-message-type", "grpc-status"] {
        m.insert(k, MetadataValue::from_static("x"));
    }
    m.insert("x-user", MetadataValue::from_static("kept"));
    m.insert("grpc-timeout", MetadataValue::from_static("1S"));
    let h = m.into_sanitized_headers();
    assert_eq!(h.len(), 2);
    assert_eq!(h["x-user"], "kept");
    assert_eq!(h["grpc-timeout"], "1S");
}

#[test]
fn bin_round_trip() {
    let mut m = MetadataMap::new();
    m.insert_bin("trace-bin", BinaryMetadataValue::from_bytes(&[0, 255, 7]));
    let back = MetadataMap::from_headers(m.into_headers());
    assert_eq!(back.get_bin("trace-bin").unwrap().to_bytes().unwrap().as_ref(), &[0u8, 255, 7]);
}
```

- [ ] **Step 2:** Run `cargo test -p grpc-compio --test metadata`. Expected: FAIL, unresolved module `metadata`.
- [ ] **Step 3: Fork.** Copy the 5 files and add the headers. Then:
  - replace `crate::BoxError` with a local `type BoxError = Box<dyn std::error::Error>`, which drops the `Send + Sync`,
  - remove the `is_send_sync` test in `map.rs`,
  - keep `GRPC_TIMEOUT_HEADER` and the reserved-header list unchanged,
  - make `from_headers`, `into_headers` and `into_sanitized_headers` `pub`, because generated code and the transport need them.
- [ ] **Step 4:** Run `cargo test -p grpc-compio`. Expected: the 3 new tests and all forked tests in `metadata/` pass.
- [ ] **Step 5:** Run the Global Constraints commands. Expected: pass.
- [ ] **Step 6:** Commit: `git commit -s -m "metadata: fork tonic 0.14.11 metadata without Send"`. Open draft PR 2, with `diff -ru <tonic>/src/metadata grpc-compio/src/metadata` in its description.

### Task 3: Status and Code (fork of tonic `status.rs`)

**Files:**
- Create: `grpc-compio/src/status.rs` from tonic `status.rs`
- Modify: `grpc-compio/src/lib.rs` (`pub use status::{Code, Status};`), `Cargo.toml` (`percent-encoding`, `tracing`), `THIRD-PARTY.md`
- Test: the forked tests, plus `grpc-compio/tests/status.rs`

**Interfaces:**
- Consumes: `MetadataMap`, `GRPC_CONTENT_TYPE` (Task 2).
- Produces: `Status` and `Code`, with tonic's public API minus `try_from_error`'s hyper and h2 paths. It keeps:
  - `impl From<h2::Error> for Status` and `impl From<Status> for h2::Error` (needs the `h2 = "0.4"` dependency, added here),
  - `Status::from_header_map(&HeaderMap) -> Option<Status>`,
  - `Status::add_header(&self, &mut HeaderMap) -> Result<(), Status>`,
  - `Status::into_http<B: Default>(self) -> http::Response<B>`,
  - `pub(crate) fn infer_grpc_status(trailers: Option<&HeaderMap>, status: http::StatusCode) -> Result<(), Option<Status>>`.

- [ ] **Step 1: Write the failing tests** in `grpc-compio/tests/status.rs`:

```rust
use grpc_compio::{Code, Status};

fn headers(s: &Status) -> http::HeaderMap { let mut h = http::HeaderMap::new(); s.add_header(&mut h).unwrap(); h }

#[test]
fn message_percent_round_trip() {
    let s = Status::new(Code::Internal, "héllo\n100%");
    let back = Status::from_header_map(&headers(&s)).unwrap();
    assert_eq!(back.code(), Code::Internal);
    assert_eq!(back.message(), "héllo\n100%");
}

#[test]
fn message_bad_percent_is_lenient() {
    let mut h = http::HeaderMap::new();
    h.insert("grpc-status", "13".parse().unwrap());
    h.insert("grpc-message", "%zz".parse().unwrap());
    assert_eq!(Status::from_header_map(&h).unwrap().message(), "%zz");
}

#[test]
fn unknown_status_code_maps_to_unknown() {
    for v in ["99", "abc"] {
        let mut h = http::HeaderMap::new();
        h.insert("grpc-status", v.parse().unwrap());
        assert_eq!(Status::from_header_map(&h).unwrap().code(), Code::Unknown);
    }
}

#[test]
fn details_round_trip() {
    let s = Status::with_details(Code::NotFound, "x", bytes::Bytes::from_static(&[1, 2, 3, 250]));
    assert_eq!(Status::from_header_map(&headers(&s)).unwrap().details(), &[1, 2, 3, 250]);
}

#[test]
fn http_status_maps_to_code() {
    // gRPC's http-grpc-status-mapping.md
    for (http, code) in [(400, Code::Internal), (401, Code::Unauthenticated), (403, Code::PermissionDenied),
                         (404, Code::Unimplemented), (429, Code::Unavailable), (502, Code::Unavailable),
                         (503, Code::Unavailable), (504, Code::Unavailable), (500, Code::Unknown)] {
        let resp = http::Response::builder().status(http).body(()).unwrap();
        assert_eq!(Status::from_http_response(&resp).code(), code, "HTTP {http}");
    }
}
```

- [ ] **Step 2:** Run `cargo test -p grpc-compio --test status`. Expected: FAIL, unresolved `Status`.
- [ ] **Step 3: Fork.** Copy `status.rs` and add the header. Then:
  - delete the `#[cfg(feature = "server")]` hyper paths in `try_from_error` and `from_hyper_error`,
  - keep the h2 conversions without a feature gate,
  - change `Arc<dyn Error + Send + Sync>` sources to `Rc<dyn Error>`, and `from_error(Box<dyn Error + Send + Sync>)` to `from_error(Box<dyn Error>)`,
  - remove `TimeoutExpired` and `ConnectError`, which return in the transport milestones.

  Add `pub fn from_http_response<B>(resp: &http::Response<B>) -> Status`, a thin public wrapper over `infer_grpc_status` for responses without trailers.
- [ ] **Step 4:** Run `cargo test -p grpc-compio`. Expected: the new tests and the forked status tests pass.
- [ ] **Step 5:** Run the Global Constraints commands. Expected: pass.
- [ ] **Step 6:** Commit: `git commit -s -m "status: fork tonic 0.14.11 Status and Code without Send"`. Open draft PR 3, with the upstream diff.

### Task 4: Request, Response, Extensions (fork)

**Files:**
- Create: `grpc-compio/src/{request,response,extensions}.rs` from tonic's files
- Modify: `grpc-compio/src/lib.rs` (`pub use` of `Request`, `Response`, `Extensions`, `IntoRequest`, `IntoStreamingRequest`), `Cargo.toml` (`futures-core`), `THIRD-PARTY.md`
- Test: the forked tests, plus `grpc-compio/tests/request.rs`

**Interfaces:**
- Consumes: `MetadataMap` (Task 2).
- Produces:
  - `Request<T>`: tonic's public API (`new`, `get_ref`, `get_mut`, `into_inner`, `into_parts`, `from_parts`, `metadata(_mut)`, `extensions(_mut)`, `map`, `set_timeout`), with `from_http` and `into_http` kept `pub(crate)` as in tonic,
  - new on `Request`: `set_wait_for_ready(&mut self, bool)`, `wait_for_ready(&self) -> bool`, `deadline(&self) -> Option<std::time::Instant>`, `pub(crate) fn set_deadline(&mut self, Instant)`,
  - `remote_addr(&self) -> Option<SocketAddr>`, read from a `RemoteAddr(SocketAddr)` extension that the server inserts later,
  - `IntoRequest<T>`, and `IntoStreamingRequest` with `type Stream: futures_core::Stream<Item = Self::Message> + 'static` (no `Send`),
  - `Response<T>` and `Extensions`, as in tonic.

  `peer_certs` arrives with TLS in milestone 8.

- [ ] **Step 1: Write the failing tests** in `grpc-compio/tests/request.rs`:

```rust
use grpc_compio::{Request, Response};
use std::{rc::Rc, time::Duration};

#[test]
fn request_holds_non_send_message() {
    let r = Request::new(Rc::new(5u8));
    assert_eq!(**r.get_ref(), 5);
    let resp = Response::new(Rc::new("ok"));
    assert_eq!(**resp.get_ref(), "ok");
}

#[test]
fn set_timeout_writes_grpc_timeout_metadata() {
    // tonic picks the most precise unit that fits in 8 digits.
    let mut r = Request::new(());
    r.set_timeout(Duration::from_millis(1500));
    assert_eq!(r.metadata().get("grpc-timeout").unwrap(), "1500000u");
    r.set_timeout(Duration::from_secs(200_000));
    assert_eq!(r.metadata().get("grpc-timeout").unwrap(), "200000S");
}

#[test]
fn wait_for_ready_defaults_off() {
    let mut r = Request::new(());
    assert!(!r.wait_for_ready());
    r.set_wait_for_ready(true);
    assert!(r.wait_for_ready());
}
```

  `into_http` stays `pub(crate)` with tonic's signature (`uri, method, version, sanitize_headers`), so its tests are the forked unit tests in `request.rs`.
- [ ] **Step 2:** Run `cargo test -p grpc-compio`. Expected: FAIL, unresolved `Request`.
- [ ] **Step 3: Fork.** Copy the three files and add the headers. Then:
  - remove `TcpConnectInfo`, `TlsConnectInfo`, `CertificateDer`, `CancellationToken` and every `#[cfg(feature = "server")]` / `_tls-any` block,
  - change `IntoStreamingRequest`'s `Send` bounds to `'static`,
  - add the new methods. The wait-for-ready flag and the deadline are stored as extension types (`WaitForReady(bool)`, `Deadline(Instant)`), as tonic stores its own.
- [ ] **Step 4:** Run `cargo test -p grpc-compio`. Expected: all tests pass.
- [ ] **Step 5:** Run the Global Constraints commands, plus `cargo tree -p grpc-compio -e normal | grep -E "tokio|tower|hyper"`. Expected: the checks pass, and the grep prints nothing.
- [ ] **Step 6:** Commit: `git commit -s -m "request: fork tonic 0.14.11 Request, Response, Extensions without Send"`. Open draft PR 4, with the upstream diff.

---

After Task 4, milestone 1 is complete. The next plan covers milestone 2 (codec) and milestone 3 (runtime seam and simulator).
