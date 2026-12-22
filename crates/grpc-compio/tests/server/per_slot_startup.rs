//! `PerSlot` start-up edge cases (#223): errors found after the bind fail
//! the start, a closure that panics fails it at once, a config error isn't
//! held up by a stuck slot, and a slot's servers can't run on two threads.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use grpc_compio::routing::Slot;
use grpc_compio::server::{Call, Listener, ListenerOptions, PerSlot, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Status, rt};

/// Answers every call with OK.
struct Okay;

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn okay(addr: SocketAddr) -> Router {
    Server::builder().listen(addr).fallback(Okay)
}

/// A TLS config whose provider has no TLS 1.3 cipher suite: fine for h2,
/// refused by QUIC.
#[cfg(feature = "http3")]
fn tls12_only() -> grpc_compio::transport::ServerTlsConfig {
    use rustls::pki_types::pem::PemObject;
    let pki = crate::certs::Pki::new();
    let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(pki.key.as_bytes()).unwrap();
    let cert = rustls::pki_types::CertificateDer::from_pem_slice(pki.cert.as_bytes()).unwrap();
    #[allow(deprecated)]
    let mut provider = rustls::crypto::ring::default_provider();
    provider
        .cipher_suites
        .retain(|suite| suite.version() == &rustls::version::TLS12);
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS12])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    grpc_compio::transport::ServerTlsConfig::from_rustls(Arc::new(config))
}

/// A server that fails as it would start serving (HTTP/3 without TLS 1.3)
/// fails the start: it never returns `Ok` with that server dead.
#[cfg(feature = "http3")]
#[test]
fn an_error_found_after_the_bind_fails_the_start() {
    let tls = tls12_only();
    let started = PerSlot::new(2).serve(move |_slot| {
        [
            okay(any()),
            Server::builder()
                .listen(any())
                .http3(true)
                .tls_config(tls.clone())
                .unwrap()
                .fallback(Okay),
        ]
    });
    match started {
        Err(Error::Tls(message)) => assert!(message.contains("TLS 1.3"), "{message}"),
        Err(other) => panic!("expected the HTTP/3 server's TLS error, got {other:?}"),
        Ok(server) => {
            server.shutdown();
            let _ = server.join();
            panic!("the start returned Ok with a server that can't serve");
        }
    }
}

/// A closure that panics fails the start at once, not after the startup
/// timeout.
#[test]
fn a_closure_that_panics_fails_the_start_at_once() {
    let started = Instant::now();
    let error = PerSlot::new(2)
        .startup_timeout(Duration::from_secs(60))
        .serve(|slot| {
            assert!(slot.id().get() != 1, "slot 1's closure panics");
            [okay(any())]
        })
        .expect_err("slot 1 panicked");
    assert!(error.to_string().contains("panicked"), "{error}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

/// Slot 1 never gets ready, and slot 2's closure is wrong: the start fails
/// with slot 2's error at once, without waiting out slot 1's timeout.
#[test]
fn a_config_error_does_not_wait_behind_a_stuck_slot() {
    let (release, wait) = mpsc::channel::<()>();
    let wait = Arc::new(Mutex::new(wait));
    let started = Instant::now();
    let error = PerSlot::new(3)
        .startup_timeout(Duration::from_secs(60))
        .serve(move |slot| {
            match slot.id().get() {
                1 => {
                    let _ = wait.lock().unwrap().recv();
                }
                2 => return [Server::builder().fallback(Okay)],
                _ => {}
            }
            [okay(any())]
        })
        .expect_err("slot 2's server has no address");
    assert!(error.to_string().contains("Server::listen"), "{error}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    drop(release);
}

/// Every server of a slot runs on one thread, which drains the slot's
/// inbox: a server for the same slot on another thread is refused.
#[test]
fn a_slots_servers_on_two_threads_fail_with_config_error() {
    let slot = Slot::group(1).next().unwrap();
    let first = slot.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (bound, ready) = mpsc::channel();
    let stopping = stop.clone();
    let thread = std::thread::spawn(move || {
        rt::block_on(async move {
            let listener = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
            let serving = Server::builder()
                .listener(listener)
                .slot(&first)
                .fallback(Okay)
                .serve_with_shutdown(async move {
                    while !stopping.load(std::sync::atomic::Ordering::Acquire) {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                });
            let mut serving = std::pin::pin!(serving);
            // Claim the slot, then tell the test.
            let _ = std::future::poll_fn(|cx| {
                let _ = serving.as_mut().poll(cx);
                std::task::Poll::Ready(())
            })
            .await;
            bound.send(()).unwrap();
            serving.await.unwrap();
        });
    });
    ready.recv().unwrap();
    let second = rt::block_on(async {
        let listener = Listener::bind(any(), ListenerOptions::new()).await.unwrap();
        Server::builder()
            .listener(listener)
            .slot(&slot)
            .fallback(Okay)
            .serve_with_shutdown(std::future::ready(()))
            .await
    });
    match second {
        Err(Error::Config(message)) => assert!(message.contains("thread"), "{message}"),
        other => panic!("expected Error::Config, got {other:?}"),
    }
    stop.store(true, std::sync::atomic::Ordering::Release);
    thread.join().unwrap();
}
