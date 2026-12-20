//! The runtime seam on compio-sim, with `RUSTFLAGS="--cfg compio_sim"`.
#![cfg(compio_sim)]

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use crate::common::on_host;
use grpc_compio::rt::{self, SocketOptions, TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Three tasks race to append to a log; the order depends on the seed only.
fn race(seed: u64) -> Vec<u8> {
    let mut sim = compio_sim::Builder::new().seed(seed).build().unwrap();
    sim.block_on(async {
        let log = Rc::new(RefCell::new(Vec::new()));
        let mut handles = Vec::new();
        for id in 0..3u8 {
            let log = log.clone();
            handles.push(rt::spawn(async move {
                for _ in 0..3 {
                    log.borrow_mut().push(id);
                    rt::yield_now().await;
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        Rc::try_unwrap(log).unwrap().into_inner()
    })
    .unwrap()
}

#[test]
fn same_seed_same_interleaving() {
    for seed in 0..20 {
        assert_eq!(race(seed), race(seed), "seed {seed}");
    }
}

#[test]
fn seeds_explore_different_interleavings() {
    let distinct: std::collections::HashSet<_> = (0..50).map(race).collect();
    assert!(
        distinct.len() > 5,
        "only {} interleavings in 50 seeds",
        distinct.len()
    );
}

/// Fifty minutes of virtual sleep take no wall time. One simulation, as
/// `rt::test` would run it for every seed (twice each), and the bound is
/// for one run.
#[test]
fn virtual_time_skips_long_sleeps() {
    let wall = std::time::Instant::now();
    let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
    sim.block_on(async {
        rt::sleep(Duration::from_secs(3000)).await;
    })
    .unwrap();
    assert!(wall.elapsed() < Duration::from_secs(1));
}

#[test]
fn waiting_forever_is_reported() {
    let mut sim = compio_sim::Builder::new().seed(1).build().unwrap();
    let result = sim.block_on(std::future::pending::<()>());
    assert!(
        matches!(result, Err(compio_sim::Error::Deadlock { .. })),
        "{result:?}"
    );
}

/// Reads the simulated clock when dropped, which needs the simulation to be
/// current.
struct ReadsTheClockOnDrop;

impl Drop for ReadsTheClockOnDrop {
    fn drop(&mut self) {
        // Outside the simulation this panics during the unwind, which
        // aborts the test binary.
        assert!(
            compio_sim::is_simulation(),
            "a task was dropped outside the simulation"
        );
        let _ = rt::now();
    }
}

/// A test that fails while another task still runs unwinds with its own
/// panic: the leftover task is dropped inside the simulation, so its
/// destructor can still use the runtime. Before, it was dropped after the
/// simulation was gone, panicked again during the unwind and aborted the
/// whole test binary. On compio-sim, the simulation drops them.
#[test]
#[should_panic(expected = "the test failed")]
fn a_failing_test_drops_its_tasks_inside_the_simulation() {
    rt::test(|| async {
        // Owned by the task from the start, polled or not.
        let guard = ReadsTheClockOnDrop;
        rt::spawn(async move {
            let _guard = guard;
            std::future::pending::<()>().await;
        })
        .detach();
        rt::yield_now().await;
        panic!("the test failed");
    });
}

#[test]
fn bind_twice_is_addr_in_use() {
    rt::test(|| async {
        let addr: SocketAddr = "0.0.0.0:50051".parse().unwrap();
        let _a = TcpListener::bind(addr).await.unwrap();
        let err = TcpListener::bind(addr).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    });
}

/// 1 KiB socket buffers, which the kernel and compio-sim keep at their
/// minimums (4.5 KiB to send, 2.25 KiB to receive): writes wait on reads.
const TINY: SocketOptions = SocketOptions {
    send_buffer: Some(1024),
    recv_buffer: Some(1024),
};

/// A server on a machine of its own that echoes everything it reads.
/// Returns its address once it listens, and the host.
async fn echo_server(options: SocketOptions) -> (SocketAddr, crate::common::Host<()>) {
    let listening = crate::common::Trigger::default();
    let server = on_host("server", {
        let listening = listening.clone();
        async move {
            let listener =
                TcpListener::bind_with_socket_options("0.0.0.0:7".parse().unwrap(), options)
                    .await
                    .unwrap();
            listening.fire();
            loop {
                let (mut s, _) = listener.accept().await.unwrap();
                rt::spawn(async move {
                    let mut buf = vec![0; 4096];
                    loop {
                        match s.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                // compio buffers writes until a flush.
                                if s.write_all(&buf[..n]).await.is_err() || s.flush().await.is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                })
                .detach();
            }
        }
    });
    listening.wait().await;
    (SocketAddr::new(server.ip(), 7), server)
}

const SENT: usize = 100_000;

#[test]
fn large_echo_through_partial_reads_and_backpressure() {
    test_with(
        "large_echo_through_partial_reads_and_backpressure",
        // Reads return at most 7 bytes, so both ends see many short reads;
        // tiny socket buffers make writers wait on readers.
        |builder| {
            builder.max_read_chunk(7);
        },
        || {
            Box::pin(async {
                let (addr, _server) = echo_server(TINY).await;
                let data: Vec<u8> = (0..SENT as u32).map(|i| (i * 31 % 251) as u8).collect();
                let sent = data.clone();
                let client = on_host("client", async move {
                    let s = TcpStream::connect_with_socket_options(addr, TINY)
                        .await
                        .unwrap();
                    let local = s.local_addr().ip();
                    let (mut r, mut w) = tokio::io::split(s);
                    let mut back = vec![0; SENT];
                    let (written, read) =
                        futures_util::future::join(write(&mut w, &sent), r.read_exact(&mut back))
                            .await;
                    written.unwrap();
                    read.unwrap();
                    (local, back)
                });
                let client_ip = client.ip();
                let (local, out) = client.join().await;
                assert_eq!(local, client_ip);
                assert_eq!(out, data);
            })
        },
    );
}

#[test]
fn closing_one_end_gives_eof_after_data() {
    rt::test(|| async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = rt::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            s.write_all(b"bye").await.unwrap();
            s.shutdown().await.unwrap();
        });
        let mut c = TcpStream::connect(addr).await.unwrap();
        let mut all = Vec::new();
        c.read_to_end(&mut all).await.unwrap();
        assert_eq!(all, b"bye");
        server.await.unwrap();
    });
}

/// Writes all of `data`, then flushes it out of compio's write buffer.
async fn write(w: &mut (impl tokio::io::AsyncWrite + Unpin), data: &[u8]) -> std::io::Result<()> {
    w.write_all(data).await?;
    w.flush().await
}

#[test]
fn partition_delays_data_until_heal() {
    rt::test(|| async {
        let (addr, server) = echo_server(SocketOptions::default()).await;
        let server = server.machine();
        let got = on_host("client", async move {
            let client = compio_sim::machine::current().unwrap();
            let mut s = TcpStream::connect(addr).await.unwrap();
            compio_sim::net::partition(client, server);
            write(&mut s, b"ping").await.unwrap();
            let mut buf = [0; 4];
            let read = rt::timeout(Duration::from_secs(5), s.read_exact(&mut buf)).await;
            assert!(read.is_err(), "nothing crosses a partition");
            compio_sim::net::heal(client, server);
            s.read_exact(&mut buf).await.unwrap();
            buf
        })
        .join()
        .await;
        assert_eq!(&got, b"ping");
    });
}

/// A test whose simulation is set up by `configure` first.
struct Configured<C, F>(C, F);

impl<C, F, Fut> compio_sim::runner::Test for Configured<C, F>
where
    C: Fn(&mut compio_sim::Builder),
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    fn configure(&self, builder: &mut compio_sim::Builder) {
        (self.0)(builder);
    }

    fn run(&self, sim: &mut compio_sim::Sim) -> Result<(), compio_sim::Error> {
        sim.block_on((self.1)())
    }
}

/// Runs `body` on every seed, in a simulation set up by `configure`.
fn test_with(
    name: &str,
    configure: impl Fn(&mut compio_sim::Builder) + Sync,
    body: impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()>>> + Sync,
) {
    compio_sim::runner::Config::from_env().run_test(name, &Configured(configure, body));
}

#[test]
fn connect_across_partition_times_out() {
    test_with(
        "connect_across_partition_times_out",
        // As the kernel gives up on a connect after its SYN retries.
        |builder| {
            builder.connect_timeout(Some(Duration::from_secs(20)));
        },
        || {
            Box::pin(async {
                let (addr, server) = echo_server(SocketOptions::default()).await;
                compio_sim::net::partition(compio_sim::net::Group::outside(), server.machine());
                let started = rt::now();
                let err = TcpStream::connect(addr).await.unwrap_err();
                assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
                assert_eq!(rt::now() - started, Duration::from_secs(20));
            })
        },
    );
}

#[test]
fn reset_fails_both_ends() {
    rt::test(|| async {
        let (addr, server) = echo_server(SocketOptions::default()).await;
        let server = server.machine();
        on_host("client", async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            compio_sim::net::reset(server, compio_sim::net::Group::all());
            let mut buf = [0; 1];
            let err = s.read(&mut buf).await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::ConnectionReset);
        })
        .join()
        .await;
    });
}
