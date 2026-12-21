//! CONNECT heads: out-of-range cores, other targets, oversized and trickling heads, and heads split into one-byte writes.

use super::*;

/// A CONNECT to a core this server doesn't have is answered `200` naming
/// the accepting core, which serves the connection: every call works, by the
/// hop where it must.
#[test]
fn an_out_of_range_core_is_served_on_the_accepting_core() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for accepting in 0..n {
            let addr = cluster.addrs[accepting as usize];
            for k in [n, n + 1, 1000, u32::MAX] {
                let (stream, reply) = steer(addr, k).await;
                assert_eq!(
                    reply,
                    accepted(accepting),
                    "core-{k} on core {accepting}: {}",
                    String::from_utf8_lossy(&reply)
                );
                let mut send = h2_on(stream).await;
                // Not steered: every call names its owner, the accepting
                // core's own too, and works by the hop.
                for owner in 0..n {
                    let (text, hint) = where_is(&mut send, placement.key_on(owner)).await;
                    assert_from(&text, owner);
                    assert_eq!(hint, Some(owner), "core-{k} on core {accepting}");
                }
            }
        }
        cluster.stop().await;
    });
}

/// Every CONNECT target that isn't `core-<K>:<port>`, spelled exactly so,
/// is answered `400` and closed: the server is never an open proxy, and
/// nothing written after the head is answered or forwarded.
#[test]
fn any_other_connect_target_is_refused_and_closed() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        let port = addr.port();
        let targets = [
            // Hosts.
            "example.com:443".to_owned(),
            format!("127.0.0.1:{port}"),
            format!("localhost:{port}"),
            "[::1]:443".to_owned(),
            "core.example.com:443".to_owned(),
            format!("CORE-1:{port}"),
            // core-1 with a bad port.
            "core-1".to_owned(),
            "core-1:".to_owned(),
            "core-1:65536".to_owned(),
            "core-1:99999".to_owned(),
            "core-1:-1".to_owned(),
            "core-1:+80".to_owned(),
            "core-1:http".to_owned(),
            "core-1:080".to_owned(),
            format!("core-1:{port}:{port}"),
            // core- with no number, or a number that isn't one.
            format!("core-:{port}"),
            format!("core-x:{port}"),
            format!("core-1x:{port}"),
            format!("core-0x1:{port}"),
            format!("core-+1:{port}"),
            // Negative.
            format!("core--1:{port}"),
            format!("core--0:{port}"),
            // Huge: past u32, and past u64.
            format!("core-4294967296:{port}"),
            format!("core-18446744073709551616:{port}"),
            format!("core-{}:{port}", "9".repeat(200)),
        ];
        for target in &targets {
            let head = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
            let (mut stream, reply) = send_head(addr, head.as_bytes()).await;
            assert_eq!(
                reply,
                REFUSED,
                "{target}: {}",
                String::from_utf8_lossy(&reply)
            );
            // What a proxy would forward: never answered.
            let _ = stream
                .write_all(b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n")
                .await;
            let (sent, _) = closed_after(stream).await;
            assert!(
                sent.is_empty(),
                "{target}: {}",
                String::from_utf8_lossy(&sent)
            );
        }
        // The server still serves.
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let mut send = h2_on(stream).await;
        let (text, _) = where_is(&mut send, HashPlacement::new(2).key_on(1)).await;
        assert_from(&text, 1);
        cluster.stop().await;
    });
}

/// A head of exactly 1 KiB, `\r\n\r\n` included, is steered; one byte more
/// is refused and closed at once, long before the 5 s deadline.
#[test]
fn a_head_over_1_kib_is_closed() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let addr = cluster.addrs[0];
        let padded = |len: usize| {
            let start = format!("CONNECT core-1:{} HTTP/1.1\r\nX-Pad: ", addr.port());
            let pad = "a".repeat(len - start.len() - 4);
            format!("{start}{pad}\r\n\r\n").into_bytes()
        };
        let head = padded(1024);
        assert_eq!(head.len(), 1024);
        let (stream, reply) = send_head(addr, &head).await;
        assert_eq!(reply, accepted(1), "{}", String::from_utf8_lossy(&reply));
        let mut send = h2_on(stream).await;
        assert_served_on(&mut send, 1, n).await;

        for len in [1025, 4096] {
            let (stream, reply) = send_head(addr, &padded(len)).await;
            assert!(
                reply.is_empty() || reply == REFUSED,
                "{len}: {}",
                String::from_utf8_lossy(&reply)
            );
            let (_, waited) = closed_after(stream).await;
            assert!(waited < Duration::from_secs(3), "{len}: {waited:?}");
        }
        // A head with no end in sight, past 1 KiB: the same.
        let mut stream = rt::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("CONNECT core-1:{} HTTP/1.1\r\n", addr.port()).as_bytes())
            .await
            .unwrap();
        stream.write_all(&[b'a'; 2048]).await.unwrap();
        stream.flush().await.unwrap();
        let (_, waited) = closed_after(stream).await;
        assert!(waited < Duration::from_secs(3), "{waited:?}");
        cluster.stop().await;
    });
}

/// A head that keeps coming but never ends is closed 5 s after the
/// connection opened: the deadline is for the whole head, not between
/// writes.
#[test]
fn a_head_that_trickles_in_is_closed_at_the_deadline() {
    rt::test(|| async {
        let cluster = Cluster::hashed(2, plain).await;
        let addr = cluster.addrs[0];
        let started = rt::now();
        let mut stream = dial_nodelay(addr);
        stream
            .write_all(format!("CONNECT core-1:{} HTTP/1.1\r\n", addr.port()).as_bytes())
            .await
            .unwrap();
        let mut buf = [0u8; 64];
        let closed = loop {
            assert!(
                rt::now() - started < Duration::from_secs(20),
                "never closed"
            );
            // One short header line every 400 ms: 26 of them stay under 1 KiB.
            match rt::timeout(Duration::from_millis(400), stream.read(&mut buf)).await {
                Ok(Ok(0) | Err(_)) => break rt::now() - started,
                Ok(Ok(n)) => panic!("an answer: {:?}", String::from_utf8_lossy(&buf[..n])),
                Err(_) => {
                    if stream.write_all(b"X-Wait: a\r\n").await.is_err() {
                        break rt::now() - started;
                    }
                }
            }
        };
        assert!(closed >= Duration::from_millis(4800), "{closed:?}");
        assert!(closed < Duration::from_secs(9), "{closed:?}");
        cluster.stop().await;
    });
}

/// A CONNECT head sent one byte per segment is steered all the same, to
/// every core, from every core.
#[test]
fn a_connect_split_into_one_byte_writes_is_steered() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        for accepting in 0..n {
            let addr = cluster.addrs[accepting as usize];
            for k in 0..n {
                let mut stream = dial_nodelay(addr);
                for byte in connect_head(addr, k) {
                    stream.write_all(&[byte]).await.unwrap();
                    stream.flush().await.unwrap();
                    rt::sleep(Duration::from_millis(1)).await;
                }
                let reply = read_head(&mut stream).await;
                assert_eq!(reply, accepted(k), "{}", String::from_utf8_lossy(&reply));
                let mut send = h2_on(stream).await;
                assert_served_on(&mut send, k, n).await;
            }
        }
        cluster.stop().await;
    });
}
