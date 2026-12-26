//! A client that resets a stream with an empty END_STREAM DATA right behind
//! its RST_STREAM, in one write: what a gRPC Java client sends when it
//! cancels a client-streaming call whose END_STREAM was already on its way,
//! for instance once the server ended the call early. RFC 9113 §5.1 makes
//! DATA after RST_STREAM a stream error (STREAM_CLOSED), so the connection
//! must keep serving.

use std::time::Duration;

use super::*;

/// `/t.Early/Upload`: fails at once, before the client's END_STREAM, so the
/// server answers and lets go of the stream while the request is still
/// open; with `x-hold` it reads the request to its end first.
#[derive(Clone, Default)]
struct Early;

impl NamedService for Early {
    const NAME: &'static str = "t.Early";
}

impl Service for Early {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Num, Num>::default())
            .client_streaming(call, |requests| async move {
                let hold = requests.metadata().contains_key("x-hold");
                let mut requests = requests.into_inner();
                while hold && matches!(requests.message().await, Ok(Some(_))) {}
                Err(Status::invalid_argument("not this upload"))
            })
            .await
    }
}

/// When the client's RST_STREAM and DATA go out after its HEADERS.
#[derive(Clone, Copy, Debug)]
enum Late {
    /// After this many microseconds; at 0 they reach h2 with the HEADERS,
    /// before the server takes the call up.
    After(u64),
    /// Right after the server's answer.
    Answered,
    /// While the handler is still reading the request.
    Reading,
}

/// A gRPC request header block for `/t.Early/Upload`.
fn upload_block(hold: bool) -> Vec<u8> {
    let mut b = vec![0x83, 0x86]; // :method POST, :scheme http
    b.push(0x04); // :path
    literal(&mut b, "/t.Early/Upload");
    b.push(0x01); // :authority
    literal(&mut b, "localhost");
    b.extend([0x0f, 0x10]); // content-type (31)
    literal(&mut b, "application/grpc");
    b.push(0x00);
    literal(&mut b, "te");
    literal(&mut b, "trailers");
    if hold {
        b.push(0x00);
        literal(&mut b, "x-hold");
        literal(&mut b, "1");
    }
    b
}

/// What the server did after the client's RST_STREAM and DATA on `stream`:
/// `Ok` if a new call on the connection was answered, the GOAWAY code if
/// it closed the connection.
async fn after_late_reset(io: &mut rt::TcpStream, stream: u32, late: Late) -> Result<(), u32> {
    let hold = matches!(late, Late::Reading);
    send(
        io,
        &frame(HEADERS, END_HEADERS, stream, &upload_block(hold)),
    )
    .await;
    match late {
        Late::After(0) => {}
        Late::After(micros) => rt::sleep(Duration::from_micros(micros)).await,
        Late::Answered => loop {
            let (kind, flags, on, _) = read_frame(io).await.expect("the answer");
            if kind == HEADERS && on == stream && flags & END_STREAM != 0 {
                break;
            }
        },
        Late::Reading => rt::sleep(Duration::from_millis(20)).await,
    }
    let mut frames = frame(RST_STREAM, 0, stream, &RST_STREAM_CANCEL.to_be_bytes());
    frames.extend(frame(DATA, END_STREAM, stream, &[]));
    send(io, &frames).await;
    let next = stream + 2;
    let mut frames = frame(HEADERS, END_HEADERS, next, &upload_block(false));
    frames.extend(frame(DATA, END_STREAM, next, &[]));
    send(io, &frames).await;
    loop {
        let (kind, _, on, payload) = read_frame(io).await.expect("an answer or a GOAWAY");
        match kind {
            HEADERS if on == next => return Ok(()),
            GOAWAY => return Err(u32::from_be_bytes(payload[4..8].try_into().unwrap())),
            _ => {}
        }
    }
}

/// The client's reset can reach h2 before the server takes the call up,
/// while the handler runs, or around the server's answer and its own reset
/// of the stream; no order may close the connection.
#[test]
fn data_after_the_clients_reset_keeps_the_connection() {
    rt::test(|| async {
        let server = start(Early, Server::builder()).await;
        let mut closed = Vec::new();
        for round in 0..80u64 {
            let late = match round % 10 {
                8 => Late::Answered,
                9 => Late::Reading,
                n => Late::After(n * 100),
            };
            let mut io = raw_client(server.addr, &[]).await;
            for stream in [1, 5, 9, 13] {
                if let Err(code) = after_late_reset(&mut io, stream, late).await {
                    closed.push((late, stream, code));
                    break;
                }
            }
        }
        assert!(
            closed.is_empty(),
            "connections closed (when, stream, GOAWAY code): {closed:?}"
        );
        server.shutdown().await;
    });
}

/// The late DATA the server keeps from h2 still counts against the
/// connection window: it gives the bytes back, exactly once, and answers
/// the stream with STREAM_CLOSED once, so the client can send a whole
/// window again.
#[test]
fn late_data_goes_back_to_the_connection_window() {
    const PING: u8 = 0x6;
    const WINDOW: usize = 65_535;
    rt::test(|| async {
        // The protocol's windows, so the server opens none wider by itself.
        let builder = Server::builder()
            .initial_connection_window_size(WINDOW as u32)
            .initial_stream_window_size(WINDOW as u32)
            .http2_adaptive_window(false);
        let server = start(Early, builder).await;
        let mut io = raw_client(server.addr, &[]).await;
        // A whole connection window of DATA on a stream the client reset.
        let mut frames = frame(HEADERS, END_HEADERS, 1, &upload_block(true));
        frames.extend(frame(RST_STREAM, 0, 1, &RST_STREAM_CANCEL.to_be_bytes()));
        let mut left = WINDOW;
        while left > 0 {
            let n = left.min(16_384);
            left -= n;
            let flags = if left == 0 { END_STREAM } else { 0 };
            frames.extend(frame(DATA, flags, 1, &vec![0; n]));
        }
        frames.extend(frame(PING, 0, 0, &[1; 8]));
        send(&mut io, &frames).await;
        let (mut returned, mut closed) = (0, 0);
        loop {
            let (kind, flags, on, payload) = read_frame(&mut io).await.expect("the PING's ACK");
            match kind {
                WINDOW_UPDATE if on == 0 => {
                    returned += u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
                }
                RST_STREAM if on == 1 => {
                    let code = u32::from_be_bytes(payload[..4].try_into().unwrap());
                    if code == STREAM_CLOSED {
                        closed += 1;
                    }
                }
                GOAWAY => panic!("connection closed: {payload:?}"),
                PING if flags & ACK != 0 => break,
                _ => {}
            }
        }
        assert_eq!(returned, WINDOW, "the late DATA's bytes, given back");
        assert_eq!(closed, 1, "one STREAM_CLOSED");
        // A whole window again, on a call the server reads to its end.
        let message = framed(&vec![0; WINDOW - 5]);
        let mut frames = frame(HEADERS, END_HEADERS, 3, &upload_block(true));
        let mut chunks = message.chunks(16_384).peekable();
        while let Some(chunk) = chunks.next() {
            let flags = if chunks.peek().is_none() {
                END_STREAM
            } else {
                0
            };
            frames.extend(frame(DATA, flags, 3, chunk));
        }
        send(&mut io, &frames).await;
        loop {
            let (kind, _, on, payload) = read_frame(&mut io).await.expect("an answer");
            match kind {
                HEADERS if on == 3 => break,
                RST_STREAM if on == 3 => panic!("stream 3 reset: {payload:?}"),
                GOAWAY => panic!("connection closed: {payload:?}"),
                _ => {}
            }
        }
        drop(io);
        server.shutdown().await;
    });
}

/// A client that resets many calls in a burst, then sends all their late
/// DATA: each reset stream is remembered until its DATA comes, well past
/// 16 of them.
#[test]
fn a_burst_of_resets_then_their_late_data_keeps_the_connection() {
    const CALLS: u32 = 64;
    rt::test(|| async {
        // The burst may land before the server takes the calls up: h2 allows
        // only 20 such resets by default (rapid-reset protection).
        let builder = Server::builder().http2_max_pending_accept_reset_streams(256);
        let server = start(Early, builder).await;
        let mut closed = Vec::new();
        for round in 0..8 {
            let mut io = raw_client(server.addr, &[]).await;
            let streams: Vec<u32> = (0..CALLS).map(|i| 2 * i + 1).collect();
            let mut heads = Vec::new();
            for &stream in &streams {
                heads.extend(frame(HEADERS, END_HEADERS, stream, &upload_block(false)));
            }
            send(&mut io, &heads).await;
            if round % 2 == 1 {
                rt::sleep(Duration::from_micros(200)).await;
            }
            let mut late = Vec::new();
            for &stream in &streams {
                late.extend(frame(
                    RST_STREAM,
                    0,
                    stream,
                    &RST_STREAM_CANCEL.to_be_bytes(),
                ));
            }
            for &stream in &streams {
                late.extend(frame(DATA, END_STREAM, stream, &[]));
            }
            let next = 2 * CALLS + 1;
            late.extend(frame(HEADERS, END_HEADERS, next, &upload_block(false)));
            late.extend(frame(DATA, END_STREAM, next, &[]));
            send(&mut io, &late).await;
            loop {
                let (kind, _, on, payload) = read_frame(&mut io).await.expect("an answer");
                match kind {
                    HEADERS if on == next => break,
                    GOAWAY => {
                        closed.push((round, u32::from_be_bytes(payload[4..8].try_into().unwrap())));
                        break;
                    }
                    _ => {}
                }
            }
        }
        assert!(
            closed.is_empty(),
            "connections closed (round, GOAWAY code): {closed:?}"
        );
        server.shutdown().await;
    });
}

/// Late DATA past the stream's window is not hidden: a client that resets
/// a stream and then overruns the flow-control window on it still loses
/// the connection.
#[test]
fn late_data_past_the_window_closes_the_connection() {
    const PING: u8 = 0x6;
    const WINDOW: usize = 65_535;
    rt::test(|| async {
        let builder = Server::builder()
            .initial_connection_window_size(WINDOW as u32)
            .initial_stream_window_size(WINDOW as u32)
            .http2_adaptive_window(false)
            .max_frame_size(1 << 20);
        let server = start(Early, builder).await;
        let mut io = raw_client(server.addr, &[]).await;
        // A whole window of late DATA, which is hidden, then more than a
        // window in one frame, sent without waiting for any WINDOW_UPDATE.
        let mut frames = frame(HEADERS, END_HEADERS, 1, &upload_block(true));
        frames.extend(frame(RST_STREAM, 0, 1, &RST_STREAM_CANCEL.to_be_bytes()));
        frames.extend(frame(DATA, 0, 1, &vec![0; WINDOW]));
        frames.extend(frame(DATA, END_STREAM, 1, &vec![0; WINDOW + 1]));
        frames.extend(frame(PING, 0, 0, &[1; 8]));
        send(&mut io, &frames).await;
        let code = loop {
            let (kind, flags, _, payload) = read_frame(&mut io).await.expect("a GOAWAY");
            match kind {
                GOAWAY => break u32::from_be_bytes(payload[4..8].try_into().unwrap()),
                PING if flags & ACK != 0 => panic!("the overrun was let through"),
                _ => {}
            }
        };
        // FLOW_CONTROL_ERROR, or PROTOCOL_ERROR when h2 still holds the
        // stream: either way the overrun ends the connection.
        assert!(
            code == FLOW_CONTROL_ERROR || code == PROTOCOL_ERROR,
            "GOAWAY code {code}"
        );
        drop(io);
        server.shutdown().await;
    });
}
