//! Every example of the skill.

use grpc_compio::rt;
use skill_migrating_from_tonic::{health, layers, reflection, streaming, tls};

#[test]
fn streaming() {
    rt::test(|| async { streaming::run().await.unwrap() });
}

#[test]
fn tls() {
    rt::test(|| async { tls::run().await.unwrap() });
}

#[test]
fn layers() {
    rt::test(|| async { layers::run().await.unwrap() });
}

#[test]
fn health() {
    rt::test(|| async { health::run().await.unwrap() });
}

#[test]
fn reflection() {
    rt::test(|| async { reflection::run().await.unwrap() });
}

#[test]
fn per_slot() {
    rt::test(|| async { skill_migrating_from_tonic::per_slot::run().await.unwrap() });
}
