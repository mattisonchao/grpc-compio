//! Every example of the skill, on compio and on compio-sim.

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

// `PerCoreServer::start` runs its cores on OS threads, which compio-sim
// simulates only inside a simulated process with cores
// (`compio_sim::process::Builder::cores`); the server skill's tests cover
// that. Here it runs on compio.
#[cfg(not(compio_sim))]
#[test]
fn per_core() {
    rt::test(|| async { skill_migrating_from_tonic::per_core::run().await.unwrap() });
}
