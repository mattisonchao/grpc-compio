//! The deterministic runtime itself. Run with
//! `RUSTFLAGS="--cfg grpc_compio_sim"`.
#![cfg(grpc_compio_sim)]

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::rt::sim::{self, Config};
use grpc_compio::rt::{self, TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Three tasks race to append to a log; the order depends on the seed only.
fn race(seed: u64) -> Vec<u8> {
    sim::run(seed, Config::default(), async {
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

#[test]
fn virtual_time_skips_long_sleeps() {
    let wall = std::time::Instant::now();
    sim::run(1, Config::default(), async {
        rt::sleep(Duration::from_secs(3000)).await;
    });
    assert!(wall.elapsed() < Duration::from_secs(1));
}

#[test]
#[should_panic(expected = "simulation stalled")]
fn waiting_forever_is_reported() {
    sim::run(1, Config::default(), std::future::pending::<()>());
}

/// Reads the simulated clock when dropped.
struct ReadsTheClockOnDrop;

impl Drop for ReadsTheClockOnDrop {
    fn drop(&mut self) {
        let _ = rt::now();
    }
}

/// A test that fails while another task still runs unwinds with its own
/// panic: the leftover task is dropped inside the simulation, so its
/// destructor can still use the runtime. Before, it was dropped after the
/// simulation was gone, panicked again during the unwind and aborted the
/// whole test binary.
#[test]
#[should_panic(expected = "the test failed")]
fn a_failing_test_drops_its_tasks_inside_the_simulation() {
    sim::run(1, Config::default(), async {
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
    sim::run(1, Config::default(), async {
        let addr: SocketAddr = "10.0.0.1:50051".parse().unwrap();
        let _a = TcpListener::bind(addr).await.unwrap();
        let err = TcpListener::bind(addr).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
    });
}

const SERVER: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
const CLIENT: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));

/// A server on 10.0.0.1 that echoes everything it reads.
async fn echo_server() -> SocketAddr {
    let listener = TcpListener::bind(SocketAddr::new(SERVER, 7)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    sim::spawn_on_host(SERVER, async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            rt::spawn(async move {
                let mut buf = vec![0; 4096];
                loop {
                    match s.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            if s.write_all(&buf[..n]).await.is_err() {
                                return;
                            }
                        }
                    }
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

#[test]
fn large_echo_through_partial_reads_and_backpressure() {
    let config = Config {
        max_read_chunk: 7,
        socket_buffer: 1024,
        ..Config::default()
    };
    sim::check(config, || async {
        let addr = echo_server().await;
        let data: Vec<u8> = (0..100_000u32).map(|i| (i * 31 % 251) as u8).collect();
        let sent = data.clone();
        let out = sim::spawn_on_host(CLIENT, async move {
            let s = TcpStream::connect(addr).await.unwrap();
            assert_eq!(s.local_addr().ip(), CLIENT);
            let (mut r, mut w) = tokio::io::split(s);
            let writer = rt::spawn(async move { w.write_all(&sent).await.unwrap() });
            let mut back = vec![0; sent_len()];
            r.read_exact(&mut back).await.unwrap();
            writer.await.unwrap();
            back
        })
        .await
        .unwrap();
        assert_eq!(out, data);
    });
}

fn sent_len() -> usize {
    100_000
}

#[test]
fn partition_delays_data_until_heal() {
    sim::run(3, Config::default(), async {
        let addr = echo_server().await;
        let got = sim::spawn_on_host(CLIENT, async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            sim::net::partition(CLIENT, SERVER);
            s.write_all(b"ping").await.unwrap();
            let mut buf = [0; 4];
            let read = rt::timeout(Duration::from_secs(5), s.read_exact(&mut buf)).await;
            assert!(read.is_err(), "nothing crosses a partition");
            sim::net::heal(CLIENT, SERVER);
            s.read_exact(&mut buf).await.unwrap();
            buf
        })
        .await
        .unwrap();
        assert_eq!(&got, b"ping");
    });
}

#[test]
fn connect_across_partition_times_out() {
    sim::run(4, Config::default(), async {
        let addr = echo_server().await;
        sim::net::partition(CLIENT, SERVER);
        let err = sim::spawn_on_host(CLIENT, TcpStream::connect(addr))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    });
}

#[test]
fn reset_host_fails_both_ends() {
    sim::run(5, Config::default(), async {
        let addr = echo_server().await;
        sim::spawn_on_host(CLIENT, async move {
            let mut s = TcpStream::connect(addr).await.unwrap();
            sim::net::reset_host(SERVER);
            let mut buf = [0; 1];
            let err = s.read(&mut buf).await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::ConnectionReset);
        })
        .await
        .unwrap();
    });
}

#[test]
fn closing_one_end_gives_eof_after_data() {
    sim::run(6, Config::default(), async {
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
