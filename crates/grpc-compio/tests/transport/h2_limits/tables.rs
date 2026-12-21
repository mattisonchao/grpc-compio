//! HPACK header tables, encoder table caps, and DATA frames growing to what the peer allows.

use super::*;

// HPACK tables.

/// A request header block that first moves the HPACK table to 4096 bytes,
/// then names `:method POST`, `:scheme http` and `:path /` from the static
/// table.
fn headers_resizing_to_4096() -> Vec<u8> {
    frame(
        HEADERS,
        END_HEADERS | END_STREAM,
        1,
        &[0x3f, 0xe1, 0x1f, 0x83, 0x86, 0x84],
    )
}

#[test]
fn the_server_holds_clients_to_its_header_table_size() {
    rt::test(|| async {
        for (size, refused) in [(None, false), (Some(1024), true)] {
            let builder = Server::builder().http2_header_table_size(size);
            let server = start(Svc::default(), builder).await;
            let (mut io, _) = raw_client(server.addr).await;
            send(&mut io, &headers_resizing_to_4096()).await;
            if refused {
                assert_eq!(goaway_code(&mut io).await, Some(PROTOCOL_ERROR));
            } else {
                // Answered, whatever the answer.
                let answer = until(&mut io, HEADERS).await.expect("an answer");
                assert_eq!(answer.stream, 1);
            }
            drop(io);
            server.shutdown().await;
        }
    });
}

#[test]
fn the_channel_holds_the_server_to_its_header_table_size() {
    rt::test(|| async {
        let (addr, accepted) = raw_server().await;
        let c = client(endpoint(addr).http2_header_table_size(1024));
        let calling = rt::spawn(async move { echo(&c, 0, 0, 0).await });
        let (mut io, _) = accepted.await.unwrap();
        until(&mut io, HEADERS).await.expect("the request");
        // A response block that grows the table past what the channel
        // allows, then `:status 200`.
        let block = [0x3f, 0xe1, 0x1f, 0x88];
        send(&mut io, &frame(HEADERS, END_HEADERS, 1, &block)).await;
        assert_eq!(goaway_code(&mut io).await, Some(PROTOCOL_ERROR));
        assert!(calling.await.unwrap().is_err());
    });
}

/// Who sent a frame through a [`tap`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Side {
    Client,
    Server,
}

/// The frames seen through a tap: who sent each, its type and length.
type Seen = Rc<RefCell<Vec<(Side, u8, usize)>>>;

/// A relay to `target` that notes every frame passing it.
async fn tap(target: SocketAddr) -> (SocketAddr, Seen) {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Seen::default();
    let log = seen.clone();
    rt::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let server = rt::TcpStream::connect(target).await.unwrap();
        let (client_read, client_write) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        rt::spawn(pipe(client_read, server_write, Side::Client, log.clone())).detach();
        rt::spawn(pipe(server_read, client_write, Side::Server, log)).detach();
    })
    .detach();
    (addr, seen)
}

async fn pipe(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    who: Side,
    seen: Seen,
) {
    if who == Side::Client {
        let mut preface = [0u8; 24];
        if from.read_exact(&mut preface).await.is_err() || send_ok(&mut to, &preface).await.is_err()
        {
            return;
        }
    }
    while let Some(frame) = read_frame(&mut from).await {
        seen.borrow_mut()
            .push((who, frame.kind, frame.payload.len()));
        let bytes = self::frame(frame.kind, frame.flags, frame.stream, &frame.payload);
        if send_ok(&mut to, &bytes).await.is_err() {
            return;
        }
    }
    let _ = to.shutdown().await;
}

/// The lengths of the HEADERS frames `who` sent.
fn header_blocks(seen: &Seen, who: Side) -> Vec<usize> {
    seen.borrow()
        .iter()
        .filter(|(from, kind, _)| *from == who && *kind == HEADERS)
        .map(|(_, _, len)| *len)
        .collect()
}

#[test]
fn the_servers_encoder_table_can_be_capped() {
    rt::test(|| async {
        for (cap, indexes) in [(None, true), (Some(0), false)] {
            let builder = Server::builder().http2_encoder_header_table_size(cap);
            let server = start(Svc::default(), builder).await;
            let (addr, seen) = tap(server.addr).await;
            let c = client(endpoint(addr));
            // Two calls with the same 200-byte response header.
            echo(&c, 0, 200, 0).await.unwrap();
            echo(&c, 0, 200, 0).await.unwrap();
            // Headers, then trailers, per call.
            let blocks = header_blocks(&seen, Side::Server);
            assert_eq!(blocks.len(), 4, "{blocks:?}");
            let (first, second) = (blocks[0], blocks[2]);
            if indexes {
                assert!(second + 100 < first, "{blocks:?}");
            } else {
                // The first block also carries the table's new size.
                assert!(first - second <= 1, "{blocks:?}");
            }
            server.shutdown().await;
        }
    });
}

#[test]
fn the_channels_encoder_table_can_be_capped() {
    rt::test(|| async {
        for (cap, indexes) in [(None, true), (Some(0), false)] {
            let server = start(Svc::default(), Server::builder()).await;
            let (addr, seen) = tap(server.addr).await;
            let c = connected(endpoint(addr).http2_encoder_header_table_size(cap)).await;
            // Two calls with the same 200 bytes of request metadata.
            echo(&c, 200, 0, 0).await.unwrap();
            echo(&c, 200, 0, 0).await.unwrap();
            let blocks = header_blocks(&seen, Side::Client);
            assert_eq!(blocks.len(), 2, "{blocks:?}");
            if indexes {
                assert!(blocks[1] + 100 < blocks[0], "{blocks:?}");
            } else {
                // The first block also carries the table's new size.
                assert!(blocks[0] - blocks[1] <= 1, "{blocks:?}");
            }
            server.shutdown().await;
        }
    });
}

#[test]
fn data_frames_grow_to_what_the_peer_allows() {
    rt::test(|| async {
        for (max, large) in [(None, false), (Some(1 << 20), true)] {
            let server = start(Svc::default(), Server::builder().max_frame_size(max)).await;
            let (addr, seen) = tap(server.addr).await;
            let c = client(endpoint(addr).max_frame_size(max));
            // 256 KiB each way.
            let req = Request::new(Num {
                value: 1,
                pad: vec![7; 256 * 1024],
            });
            let echoed = c.unary(req, ECHO, Codec::default()).await.unwrap();
            assert_eq!(echoed.into_inner().pad.len(), 256 * 1024);
            for who in [Side::Client, Side::Server] {
                let largest = seen
                    .borrow()
                    .iter()
                    .filter(|(from, kind, _)| *from == who && *kind == DATA)
                    .map(|(_, _, len)| *len)
                    .max()
                    .unwrap();
                if large {
                    assert!(largest > 16 * 1024, "{who:?}: {largest}");
                } else {
                    assert!(largest <= 16 * 1024, "{who:?}: {largest}");
                }
            }
            server.shutdown().await;
        }
    });
}
