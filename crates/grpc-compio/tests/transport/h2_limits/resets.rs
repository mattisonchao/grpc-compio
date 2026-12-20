//! Rapid-reset limits: streams reset before the server takes them up, and
//! streams either side resets for the other's protocol errors.

use super::*;

const RST_STREAM: u8 = 0x3;
const ENHANCE_YOUR_CALM: u32 = 0xb;

/// `content-type: application/grpc`, HPACK-encoded (a literal, its name from
/// the static table).
fn grpc_content_type() -> Vec<u8> {
    let mut block = vec![0x0f, 0x10, 16];
    block.extend_from_slice(b"application/grpc");
    block
}

/// A request header block for [`ECHO`] on `stream`, with its body to come:
/// the server takes the call up and waits for the message.
fn request_on(stream: u32) -> Vec<u8> {
    // `:method POST`, `:scheme http`, `:authority t` and `:path`.
    let mut block = vec![0x83, 0x86, 0x01, 0x01, b't', 0x04, ECHO.len() as u8];
    block.extend_from_slice(ECHO.as_bytes());
    block.extend(grpc_content_type());
    frame(HEADERS, END_HEADERS, stream, &block)
}

/// Trailers on `stream` without END_STREAM: a malformed message, which the
/// receiver answers by resetting the stream itself (a local error reset).
/// The block is `accept-encoding: gzip, deflate` from the static table.
fn trailers_without_end_stream(stream: u32) -> Vec<u8> {
    frame(HEADERS, END_HEADERS, stream, &[0x90])
}

/// Sends a PING after what is already sent: the GOAWAY code if the peer
/// sends one first, `None` if it answers the PING.
async fn calmed(io: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> Option<u32> {
    send(io, &frame(PING, 0, 0, &[0; 8])).await;
    loop {
        let frame = read_frame(io).await.expect("a GOAWAY or the PING's ACK");
        match frame.kind {
            GOAWAY => {
                let p = &frame.payload;
                return Some(u32::from_be_bytes([p[4], p[5], p[6], p[7]]));
            }
            PING if frame.flags & ACK != 0 => return None,
            _ => {}
        }
    }
}

/// Real sockets only: the burst has to reach h2 in one read, before the
/// server takes a stream up. compio-sim may deliver it in pieces, and a
/// stream the server has taken up no longer counts.
#[cfg(not(compio_sim))]
#[test]
fn the_server_limits_streams_reset_before_it_takes_them_up() {
    const CANCEL: u32 = 0x8;
    rt::test(|| async {
        for (max, calm) in [(None, false), (Some(2), true)] {
            let builder = Server::builder().http2_max_pending_accept_reset_streams(max);
            let server = start(Svc::default(), builder).await;
            let (mut io, _) = raw_client(server.addr).await;
            // Three streams opened and cancelled in one write: all three
            // reset before the server takes any up. h2's default allows 20.
            let mut burst = Vec::new();
            for stream in [1, 3, 5] {
                burst.extend(request_on(stream));
                burst.extend(frame(RST_STREAM, 0, stream, &CANCEL.to_be_bytes()));
            }
            send(&mut io, &burst).await;
            let expected = calm.then_some(ENHANCE_YOUR_CALM);
            assert_eq!(calmed(&mut io).await, expected, "limit {max:?}");
            drop(io);
            server.shutdown().await;
        }
    });
}

#[test]
fn the_server_limits_streams_it_resets_for_client_errors() {
    rt::test(|| async {
        for (max, calm) in [(None, false), (Some(2), true)] {
            let builder = Server::builder().http2_max_local_error_reset_streams(max);
            let server = start(Svc::default(), builder).await;
            let (mut io, _) = raw_client(server.addr).await;
            // Three malformed streams, each reset by the server. h2's
            // default allows 1024.
            let mut burst = Vec::new();
            for stream in [1, 3, 5] {
                burst.extend(request_on(stream));
                burst.extend(trailers_without_end_stream(stream));
            }
            send(&mut io, &burst).await;
            let expected = calm.then_some(ENHANCE_YOUR_CALM);
            assert_eq!(calmed(&mut io).await, expected, "limit {max:?}");
            drop(io);
            server.shutdown().await;
        }
    });
}

#[test]
fn the_channel_limits_streams_it_resets_for_server_errors() {
    rt::test(|| async {
        for (max, calm) in [(None, false), (Some(1), true)] {
            let (addr, accepted) = raw_server().await;
            let c = Rc::new(client(
                endpoint(addr).http2_max_local_error_reset_streams(max),
            ));
            let calls: Vec<_> = (0..2)
                .map(|_| {
                    let c = c.clone();
                    rt::spawn(async move { echo(&c, 0, 0, 0).await })
                })
                .collect();
            let (mut io, _) = accepted.await.unwrap();
            let mut streams = Vec::new();
            while streams.len() < 2 {
                let request = until(&mut io, HEADERS).await.expect("a request");
                streams.push(request.stream);
            }
            // Each response is malformed: `:status 200` (a gRPC response,
            // so the call waits for more), then trailers
            // without END_STREAM. The channel resets both; past its limit,
            // it closes the connection instead.
            let mut answers = Vec::new();
            for &stream in &streams {
                let mut head = vec![0x88];
                head.extend(grpc_content_type());
                answers.extend(frame(HEADERS, END_HEADERS, stream, &head));
                answers.extend(trailers_without_end_stream(stream));
            }
            send(&mut io, &answers).await;
            let mut resets = 0;
            let goaway = loop {
                let Some(frame) = read_frame(&mut io).await else {
                    break None;
                };
                match frame.kind {
                    RST_STREAM => {
                        resets += 1;
                        if resets == 2 {
                            break None;
                        }
                    }
                    GOAWAY => {
                        let p = &frame.payload;
                        break Some(u32::from_be_bytes([p[4], p[5], p[6], p[7]]));
                    }
                    _ => {}
                }
            };
            let expected = calm.then_some(ENHANCE_YOUR_CALM);
            assert_eq!(goaway, expected, "limit {max:?}, {resets} resets");
            for call in calls {
                assert!(call.await.unwrap().is_err());
            }
        }
    });
}
