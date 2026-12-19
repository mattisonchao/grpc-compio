//! The runtime seam, run on compio or (with `--cfg grpc_compio_sim`) on the
//! deterministic runtime.

use std::time::Duration;

use grpc_compio::rt::{self, JoinError, TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn spawn_and_join() {
    rt::test(|| async {
        let handle = rt::spawn(async { 40 + 2 });
        assert_eq!(handle.await.unwrap(), 42);
    });
}

#[test]
fn dropping_handle_cancels_task() {
    rt::test(|| async {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let handle = rt::spawn(async move {
            rt::sleep(Duration::from_secs(10)).await;
            let _ = tx.send(());
        });
        drop(handle);
        rt::sleep(Duration::from_millis(20)).await;
        assert!(rx.try_recv().is_err(), "cancelled task must not finish");
    });
}

#[test]
fn detached_task_keeps_running() {
    rt::test(|| async {
        let (tx, rx) = std::sync::mpsc::channel::<u8>();
        rt::spawn(async move {
            rt::sleep(Duration::from_millis(5)).await;
            let _ = tx.send(7);
        })
        .detach();
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(rx.try_recv().unwrap(), 7);
    });
}

#[test]
fn timeout_fires_and_passes() {
    rt::test(|| async {
        let slow = rt::timeout(Duration::from_millis(10), rt::sleep(Duration::from_secs(5))).await;
        assert!(slow.is_err());
        let fast = rt::timeout(Duration::from_secs(5), async { 1 }).await;
        assert_eq!(fast.unwrap(), 1);
    });
}

#[test]
fn sleep_advances_clock() {
    rt::test(|| async {
        let start = rt::now();
        rt::sleep(Duration::from_millis(30)).await;
        assert!(rt::now() - start >= Duration::from_millis(30));
    });
}

#[test]
fn tcp_echo() {
    rt::test(|| async {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = rt::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0; 11];
            stream.read_exact(&mut buf).await.unwrap();
            stream.write_all(&buf).await.unwrap();
            stream.flush().await.unwrap();
        });
        let mut client = TcpStream::connect(addr).await.unwrap();
        assert_eq!(client.peer_addr(), addr);
        client.write_all(b"hello world").await.unwrap();
        client.flush().await.unwrap();
        let mut back = vec![0; 11];
        client.read_exact(&mut back).await.unwrap();
        assert_eq!(&back, b"hello world");
        server.await.unwrap();
    });
}

#[test]
fn connect_to_nothing_is_refused() {
    rt::test(|| async {
        // On compio, a port held by a socket that is bound but never listens:
        // no other process can take it, so the dial is refused every time.
        #[cfg(not(grpc_compio_sim))]
        let held = {
            let socket =
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
            socket
                .bind(
                    &"127.0.0.1:0"
                        .parse::<std::net::SocketAddr>()
                        .unwrap()
                        .into(),
                )
                .unwrap();
            socket
        };
        #[cfg(not(grpc_compio_sim))]
        let addr = held.local_addr().unwrap().as_socket().unwrap();
        // Only Linux refuses a dial to a bound socket that doesn't listen;
        // macOS drops it and the dial times out, so there the port is freed.
        #[cfg(all(not(grpc_compio_sim), not(target_os = "linux")))]
        drop(held);
        // The simulated network has no other process: a port a listener
        // bound and dropped stays free.
        #[cfg(grpc_compio_sim)]
        let addr = {
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            l.local_addr().unwrap()
        };
        let err = TcpStream::connect(addr).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::ConnectionRefused);
    });
}

#[allow(dead_code)]
fn join_error_is_an_error(e: JoinError) -> Box<dyn std::error::Error> {
    Box::new(e)
}
