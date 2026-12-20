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

// `PerCoreServer::start` runs its cores on OS threads on compio, and on the
// cores of the calling simulated process on compio-sim: there, `run` runs
// in a process with two.
#[test]
fn per_core() {
    rt::test(|| async {
        #[cfg(not(compio_sim))]
        skill_migrating_from_tonic::per_core::run().await.unwrap();
        #[cfg(compio_sim)]
        {
            let (done, ran) = futures_channel::oneshot::channel();
            let done = std::cell::RefCell::new(Some(done));
            compio_sim::process::Builder::new("server")
                .cores(2)
                .spawn(move || {
                    let done = done.borrow_mut().take();
                    async move {
                        if let Some(done) = done {
                            skill_migrating_from_tonic::per_core::run().await.unwrap();
                            let _ = done.send(());
                        }
                    }
                });
            ran.await.expect("the server process ran the example");
        }
    });
}
