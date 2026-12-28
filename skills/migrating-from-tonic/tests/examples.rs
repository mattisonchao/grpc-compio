//! Every example of the skill.

use grpc_compio::rt;
use skill_migrating_from_tonic::{health, interceptors, reflection, streaming, tls};

#[test]
fn streaming() {
    rt::test(|| async { streaming::run().await.unwrap() });
}

#[test]
fn tls() {
    rt::test(|| async { tls::run().await.unwrap() });
}

#[test]
fn interceptors() {
    rt::test(|| async { interceptors::run().await.unwrap() });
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
