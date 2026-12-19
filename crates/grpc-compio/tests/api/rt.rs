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
        #[cfg(not(any(grpc_compio_sim, compio_sim)))]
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
        #[cfg(not(any(grpc_compio_sim, compio_sim)))]
        let addr = held.local_addr().unwrap().as_socket().unwrap();
        // Only Linux refuses a dial to a bound socket that doesn't listen;
        // macOS drops it and the dial times out, so there the port is freed.
        #[cfg(all(not(any(grpc_compio_sim, compio_sim)), not(target_os = "linux")))]
        drop(held);
        // The simulated networks have no other process: a port a listener
        // bound and dropped stays free.
        #[cfg(any(grpc_compio_sim, compio_sim))]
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

// The built-in simulator has no socket options.
#[cfg(not(grpc_compio_sim))]
#[test]
fn tiny_socket_buffers_still_carry_everything() {
    use grpc_compio::rt::SocketOptions;

    rt::test(|| async {
        let tiny = SocketOptions {
            send_buffer: Some(1024),
            recv_buffer: Some(1024),
        };
        let listener = TcpListener::bind_with_socket_options("127.0.0.1:0".parse().unwrap(), tiny)
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let data: Vec<u8> = (0..1u32 << 20).map(|i| (i % 251) as u8).collect();
        let sent = data.clone();
        // The server reads everything, then answers with how much it got.
        let server = rt::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut got = Vec::new();
            s.read_to_end(&mut got).await.unwrap();
            assert_eq!(got, sent);
            s.write_all(&(got.len() as u64).to_be_bytes())
                .await
                .unwrap();
            s.shutdown().await.unwrap();
        });
        let mut c = TcpStream::connect_with_socket_options(addr, tiny)
            .await
            .unwrap();
        c.write_all(&data).await.unwrap();
        c.shutdown().await.unwrap();
        let mut len = [0; 8];
        c.read_exact(&mut len).await.unwrap();
        assert_eq!(u64::from_be_bytes(len), data.len() as u64);
        server.await.unwrap();
    });
}
