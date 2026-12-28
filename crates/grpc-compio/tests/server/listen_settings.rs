//! `Server::listen_backlog` and `Server::listen_only_v6`: the listening
//! sockets a server binds itself, alone and on every slot.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::task::Poll;
use std::time::Duration;

use grpc_compio::rt;
use grpc_compio::server::{Router, Server, Slots};
use grpc_compio::transport::Error;

use super::slots::{end_within, stop};
use crate::bridge::Labeled;
use crate::common::{Trigger, unassigned_addr};

/// No IPv6 here (some containers): the IPv6 tests are skipped.
fn no_ipv6() -> bool {
    let missing = std::net::TcpListener::bind("[::1]:0").is_err();
    if missing {
        eprintln!("no IPv6 loopback here: skipped");
    }
    missing
}

/// `server` with a fallback, listening on `addr`.
fn router(server: Server, addr: SocketAddr) -> Router {
    server.listen(addr).fallback(Labeled(String::new()))
}

/// Serves `router` until `stop`. It binds on the serve future's first poll
/// (on a port no other test gets, it doesn't wait for one), so it listens
/// once this returns.
async fn serve_alone(router: Router, stop: &Trigger) -> rt::JoinHandle<Result<(), Error>> {
    let mut serving = Box::pin(router.serve_with_shutdown(stop.clone().wait()));
    let first = std::future::poll_fn(|cx| Poll::Ready(serving.as_mut().poll(cx))).await;
    if let Poll::Ready(ended) = first {
        panic!("serving ended at once: {ended:?}");
    }
    rt::spawn(serving)
}

/// Whether a server on `[::]:port` takes IPv4 clients; it always takes
/// IPv6 ones.
fn takes_ipv4(port: u16) -> bool {
    TcpStream::connect((Ipv6Addr::LOCALHOST, port))
        .unwrap_or_else(|error| panic!("IPv6 connect to [::]:{port}: {error}"));
    match TcpStream::connect((Ipv4Addr::LOCALHOST, port)) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => false,
        Err(error) => panic!("IPv4 connect to [::]:{port}: {error}"),
    }
}

#[test]
fn a_server_may_listen_on_ipv6_alone() {
    if no_ipv6() {
        return;
    }
    rt::block_on(async {
        for only_v6 in [true, false] {
            let port = unassigned_addr().port();
            let addr = SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), port);
            let stop = Trigger::default();
            let server = Server::builder().listen_only_v6(only_v6);
            let serving = serve_alone(router(server, addr), &stop).await;
            assert_eq!(takes_ipv4(port), !only_v6, "only_v6 {only_v6}");
            stop.fire();
            serving.await.unwrap().unwrap();
        }
    });
}

#[test]
fn slots_may_listen_on_ipv6_alone() {
    if no_ipv6() {
        return;
    }
    rt::block_on(async {
        for only_v6 in [true, false] {
            let handle = Slots::new("api", 2)
                .add_server(move |_slot| {
                    let server = Server::builder().listen_only_v6(only_v6);
                    router(server, "[::]:0".parse().unwrap())
                })
                .serve();
            handle.ready().await.unwrap();
            let port = handle.local_addrs()[0].port();
            // The kernel picks a slot's socket for each connection: one
            // that took IPv4 would show in a few tries.
            for _ in 0..8 {
                assert_eq!(takes_ipv4(port), !only_v6, "only_v6 {only_v6}");
            }
            stop(handle).await;
        }
    });
}

/// How long the accept queue is, on Linux: elsewhere the kernel treats the
/// backlog, or a client that finds the queue full, another way.
#[cfg(target_os = "linux")]
mod backlog {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use grpc_compio::server::{Mailbox, SlotContext};

    use super::*;

    /// How many of `tries` clients connect to `port` on 127.0.0.1 while
    /// nothing accepts, before one waits: once the accept queue is full the
    /// kernel drops a client's SYN, and its connect waits a second for the
    /// retransmit. Linux queues one connection more than the backlog. Blocks
    /// the calling thread.
    fn connect_until_one_waits(port: u16, tries: usize) -> usize {
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let mut clients = Vec::new();
        for _ in 0..tries {
            match TcpStream::connect_timeout(&addr, Duration::from_millis(250)) {
                Ok(client) => clients.push(client),
                Err(error) if error.kind() == std::io::ErrorKind::TimedOut => break,
                Err(error) => panic!("connect to {addr}: {error}"),
            }
        }
        clients.len()
    }

    /// The server's accept loop runs on this thread, so it accepts nothing
    /// while the clients connect: with a backlog of 1, the third client waits
    /// (the fourth, had an accept been in flight). With the default, the
    /// system's largest, all of them connect.
    #[test]
    fn a_server_queues_its_backlog() {
        rt::block_on(async {
            for (backlog, most) in [(Some(1), 3), (None, 8)] {
                let addr = unassigned_addr();
                let stop = Trigger::default();
                let server = Server::builder().listen_backlog(backlog);
                let serving = serve_alone(router(server, addr), &stop).await;
                let connected = connect_until_one_waits(addr.port(), 8);
                assert!(
                    connected <= most,
                    "{connected} connected, backlog {backlog:?}"
                );
                if backlog.is_none() {
                    assert_eq!(connected, 8);
                }
                stop.fire();
                serving.await.unwrap().unwrap();
            }
        });
    }

    /// Blocks its slot's thread for a second on each message, so the slot
    /// accepts nothing meanwhile; sets the flag first.
    struct Blocker;

    impl Mailbox for Blocker {
        type Message = Arc<AtomicBool>;

        async fn on_message(&self, _slot: &SlotContext<Self>, blocks: Arc<AtomicBool>) {
            blocks.store(true, Ordering::Release);
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// On slots too: the one slot's thread is blocked while the clients
    /// connect.
    #[test]
    fn slots_queue_their_backlog() {
        rt::block_on(async {
            for (backlog, most) in [(Some(1), 3), (None, 8)] {
                let handle = Slots::new("api", 1)
                    .mailbox(|_slot| Blocker)
                    .add_server(move |_slot| {
                        let server = Server::builder().listen_backlog(backlog);
                        router(server, "127.0.0.1:0".parse().unwrap())
                    })
                    .serve();
                handle.ready().await.unwrap();
                let port = handle.local_addrs()[0].port();
                let blocks = Arc::new(AtomicBool::new(false));
                handle.mailbox(0).mail(blocks.clone()).await.unwrap();
                while !blocks.load(Ordering::Acquire) {
                    rt::sleep(Duration::from_millis(1)).await;
                }
                let connected = connect_until_one_waits(port, 8);
                assert!(
                    connected <= most,
                    "{connected} connected, backlog {backlog:?}"
                );
                if backlog.is_none() {
                    assert_eq!(connected, 8);
                }
                stop(handle).await;
            }
        });
    }
}

/// The settings are part of what a server listens on: the same on every
/// slot.
#[test]
fn slots_with_other_settings_are_a_config_error() {
    rt::block_on(async {
        let handle = Slots::new("api", 2)
            .add_server(move |slot| {
                let server = match slot.id().get() {
                    0 => Server::builder().listen_backlog(16).listen_only_v6(true),
                    _ => Server::builder(),
                };
                router(server, "[::1]:0".parse().unwrap())
            })
            .serve();
        match end_within(handle, Duration::from_secs(5)).await {
            Err(Error::Config(message)) => {
                assert!(message.contains("backlog 16"), "{message}");
                assert!(message.contains("IPv6 only"), "{message}");
            }
            ended => panic!("expected Error::Config, got {ended:?}"),
        }
    });
}
