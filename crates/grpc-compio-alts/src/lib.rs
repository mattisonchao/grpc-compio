//! ALTS (Application Layer Transport Security) for grpc-compio: the
//! transport security Google Cloud uses between its workloads, as gRPC
//! implements it.
//!
//! An ALTS connection is secured in two steps:
//!
//! 1. **Handshake.** Each side asks its ALTS handshaker service (on Google
//!    Cloud, the metadata server at `metadata.google.internal:8080`) to run
//!    the handshake for it, over the `grpc.gcp.HandshakerService/DoHandshake`
//!    stream, and relays the handshake messages to the peer. The service
//!    returns the shared key and both sides' identities (service accounts).
//! 2. **Record protocol.** Every byte after the handshake goes in frames
//!    sealed with AES-128-GCM under that key.
//!
//! This crate is a work in progress.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod pb;
// The credentials (next) are what use these; until they land only tests do.
#[allow(dead_code)]
mod handshake;
#[allow(dead_code)]
mod handshaker_client;
#[allow(dead_code)]
mod io;
#[allow(dead_code, unused_imports)]
mod record;

#[cfg(test)]
#[path = "../tests/support/fake_handshaker.rs"]
mod fake_handshaker;
