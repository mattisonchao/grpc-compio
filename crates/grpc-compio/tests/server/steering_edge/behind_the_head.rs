//! Bytes behind the head, HTTP/2 without CONNECT, servers without routing, and many concurrent steered connections.

use super::*;

/// What the client sends after `\r\n\r\n` in the same write as the head
/// goes with the connection, to whichever slot serves it: the raw HTTP/2
/// preface is answered with the server's SETTINGS, and a whole HTTP/2
/// client works.
#[test]
fn bytes_behind_the_head_in_the_same_write_are_kept() {
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        let addr = cluster.addrs[0];
        // Slot 0 itself, another slot, and one out of range.
        for (k, serving) in [(0, 0), (1, 1), (2, 2), (9, 0)] {
            // Raw: the server's first frame follows the reply.
            let mut head = connect_head(addr, k);
            head.extend_from_slice(H2_START);
            let (mut stream, reply) = send_head(addr, &head).await;
            assert_eq!(
                reply,
                accepted(serving),
                "{}",
                String::from_utf8_lossy(&reply)
            );
            let mut frame = [0u8; 9];
            rt::timeout(Duration::from_secs(5), stream.read_exact(&mut frame))
                .await
                .expect("the server answers the pipelined preface")
                .unwrap();
            assert_eq!(frame[3], 0x04, "not a SETTINGS frame: {frame:?}");

            // A whole HTTP/2 client.
            let io = rt::TcpStream::connect(addr).await.unwrap();
            let glued = Glued::new(io, connect_head(addr, k), accepted(serving));
            let mut send = h2_on(glued).await;
            if serving == k {
                assert_served_on(&mut send, k, n).await;
            }
            let other = (serving + 1) % n;
            let (text, hint) = where_is(&mut send, placement.key_on(other)).await;
            assert_from(&text, other);
            assert_eq!(hint, Some(other));
        }
        cluster.stop().await;
    });
}

/// On a server that steers, an HTTP/2 connection that never says CONNECT
/// is served as before, its preface whole even when it comes a byte at a
/// time: calls run, hopping to their owner.
#[test]
fn http2_without_connect_is_served_unchanged() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::hashed(n, plain).await;
        let placement = HashPlacement::new(n);
        for slow in [0, 64] {
            let io = dial_nodelay(cluster.addrs[0]);
            let mut send = h2_on(Dribble::new(io, slow)).await;
            for owner in 0..n {
                let (text, hint) = where_is(&mut send, placement.key_on(owner)).await;
                assert_from(&text, owner);
                assert_eq!(hint, Some(owner), "slow {slow}");
            }
        }
        // The raw preface, one byte per segment: the server's SETTINGS come
        // back.
        let mut stream = dial_nodelay(cluster.addrs[1]);
        for &byte in H2_START {
            stream.write_all(&[byte]).await.unwrap();
            stream.flush().await.unwrap();
            rt::sleep(Duration::from_millis(1)).await;
        }
        let mut frame = [0u8; 9];
        rt::timeout(Duration::from_secs(5), stream.read_exact(&mut frame))
            .await
            .expect("the server answers the preface")
            .unwrap();
        assert_eq!(frame[3], 0x04, "not a SETTINGS frame: {frame:?}");
        // Dropped first: held, it would keep the stop waiting a second for
        // its GOAWAY to be acknowledged.
        drop(stream);
        cluster.stop().await;
    });
}

/// A server without `route_by` doesn't steer: a CONNECT, to a slot or to a
/// host, goes to HTTP/2, which closes it without an HTTP/1 reply, at once
/// rather than at a deadline, and the server keeps serving.
#[test]
fn a_server_without_routing_closes_a_connect_promptly() {
    rt::test(|| async {
        let cluster = Cluster::start_unrouted(2).await;
        let addr = cluster.addrs[0];
        let heads = [
            connect_head(addr, 1),
            connect_head(addr, 7),
            b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n".to_vec(),
        ];
        for head in &heads {
            let (stream, reply) = send_head(addr, head).await;
            assert!(!reply.starts_with(b"HTTP/1."), "{reply:?}");
            let (_, waited) = closed_after(stream).await;
            assert!(waited < Duration::from_secs(3), "{waited:?}");
        }
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let mut send = h2_on(stream).await;
        let (text, hint) = where_is(&mut send, HashPlacement::new(2).key_on(1)).await;
        // No routing: the call runs where it arrives.
        assert_from(&text, 0);
        assert_eq!(hint, None);
        cluster.stop().await;
    });
}

/// Many connections steered at once, to every slot from every slot, each
/// served on its slot: its own key's calls run there without a hop, and
/// another slot's key hops.
#[test]
fn many_concurrent_steered_connections_land_on_their_slot() {
    rt::test(|| async {
        let n = 3;
        let per_pair = 6;
        let cluster = Cluster::hashed(n, plain).await;
        let mut dials = Vec::new();
        for accepting in 0..n {
            for k in 0..n {
                for _ in 0..per_pair {
                    let addr = cluster.addrs[accepting as usize];
                    dials.push(rt::spawn(async move {
                        let (stream, reply) = steer(addr, k).await;
                        assert_eq!(reply, accepted(k), "{}", String::from_utf8_lossy(&reply));
                        let mut send = h2_on(stream).await;
                        let placement = HashPlacement::new(n);
                        for _ in 0..3 {
                            assert_served_on(&mut send, k, n).await;
                        }
                        let other = (k + 1) % n;
                        let (text, hint) = where_is(&mut send, placement.key_on(other)).await;
                        assert_from(&text, other);
                        assert_eq!(hint, Some(other));
                    }));
                }
            }
        }
        for dial in dials {
            dial.await.unwrap();
        }
        cluster.stop().await;
    });
}
