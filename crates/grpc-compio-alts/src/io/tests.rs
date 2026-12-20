use std::collections::VecDeque;

use grpc_compio::rt;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;

use super::*;
use crate::record::RecordProtocol;
use crate::record::Side;

fn key_data() -> Vec<u8> {
    (0u8..44).map(|i| i.wrapping_mul(13) ^ 0xa5).collect()
}

fn protector(side: Side, max_frame_size: usize) -> Protector {
    Protector::new(
        RecordProtocol::Aes128GcmRekey,
        &key_data(),
        side,
        max_frame_size,
    )
    .unwrap()
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i * 7 % 256) as u8).collect()
}

/// Seals `messages`, one `seal` call each, as `side` would.
fn sealed(side: Side, messages: &[&[u8]]) -> BytesMut {
    let mut sealer = protector(side, 1024);
    let mut out = BytesMut::new();
    for message in messages {
        sealer.seal(message, &mut out).unwrap();
    }
    out
}

/// A stream that plays back reads and records writes, with knobs for the
/// cases a socket rarely shows.
#[derive(Default)]
struct Scripted {
    /// Each read returns the next entry; none left is the end of the stream.
    reads: VecDeque<io::Result<Vec<u8>>>,
    /// Pending reads to answer (waking at once) before each read.
    pending_reads: usize,
    written: Vec<u8>,
    /// The most one write takes.
    write_limit: Option<usize>,
    /// Pending writes to answer (waking at once) before taking bytes.
    pending_writes: usize,
    /// Writes take nothing.
    write_zero: bool,
    flushes: usize,
    shut_down: bool,
}

impl AsyncRead for Scripted {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.pending_reads > 0 {
            this.pending_reads -= 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        match this.reads.pop_front() {
            None => Poll::Ready(Ok(())),
            Some(Err(err)) => Poll::Ready(Err(err)),
            Some(Ok(mut chunk)) => {
                let n = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..n]);
                if n < chunk.len() {
                    this.reads.push_front(Ok(chunk.split_off(n)));
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncWrite for Scripted {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.pending_writes > 0 {
            this.pending_writes -= 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if this.write_zero {
            return Poll::Ready(Ok(0));
        }
        let n = buf.len().min(this.write_limit.unwrap_or(usize::MAX));
        this.written.extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().flushes += 1;
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().shut_down = true;
        Poll::Ready(Ok(()))
    }
}

/// Opens every frame `side`'s peer wrote.
fn open_written(side: Side, written: &[u8]) -> Vec<Bytes> {
    let mut opener = protector(side.peer(), 1024);
    let mut input = BytesMut::from(written);
    let mut out = Vec::new();
    while let Some(plaintext) = opener.open(&mut input).unwrap() {
        out.push(plaintext);
    }
    assert!(input.is_empty());
    out
}

#[test]
fn echoes_over_an_in_memory_pipe() {
    rt::test(|| async {
        // A small pipe, so both sides wait on each other's reads.
        let (client_io, server_io) = tokio::io::duplex(4096);
        let mut client = AltsIo::new(client_io, protector(Side::Client, 16 * 1024), Bytes::new());
        let mut server = AltsIo::new(server_io, protector(Side::Server, 1024), Bytes::new());
        let echo = rt::spawn(async move {
            let mut buf = vec![0; 3000];
            loop {
                let n = server.read(&mut buf).await.unwrap();
                if n == 0 {
                    server.shutdown().await.unwrap();
                    return;
                }
                server.write_all(&buf[..n]).await.unwrap();
                server.flush().await.unwrap();
            }
        });
        let message = pattern(200_000);
        let mut echoed = Vec::new();
        // Write and read at once: the pipe holds less than the message.
        let (mut client_read, mut client_write) = tokio::io::split(&mut client);
        let writer = async {
            for chunk in message.chunks(777) {
                client_write.write_all(chunk).await.unwrap();
            }
            client_write.shutdown().await.unwrap();
        };
        let reader = async {
            client_read.read_to_end(&mut echoed).await.unwrap();
        };
        futures_join(writer, reader).await;
        assert_eq!(echoed, message);
        echo.await.unwrap();
    });
}

/// Runs two futures to completion, interleaved.
async fn futures_join(a: impl Future<Output = ()>, b: impl Future<Output = ()>) {
    let mut a = std::pin::pin!(a);
    let mut b = std::pin::pin!(b);
    let (mut a_done, mut b_done) = (false, false);
    std::future::poll_fn(|cx| {
        if !a_done {
            a_done = a.as_mut().poll(cx).is_ready();
        }
        if !b_done {
            b_done = b.as_mut().poll(cx).is_ready();
        }
        if a_done && b_done {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

#[test]
fn works_over_tcp() {
    rt::test(|| async {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = rt::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut server = AltsIo::new(stream, protector(Side::Server, 16 * 1024), Bytes::new());
            let mut request = Vec::new();
            server.read_to_end(&mut request).await.unwrap();
            server.write_all(&request).await.unwrap();
            server.write_all(b" back").await.unwrap();
            server.shutdown().await.unwrap();
        });
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let mut client = AltsIo::new(stream, protector(Side::Client, 16 * 1024), Bytes::new());
        let message = pattern(50_000);
        client.write_all(&message).await.unwrap();
        client.shutdown().await.unwrap();
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).await.unwrap();
        assert_eq!(reply.len(), message.len() + 5);
        assert_eq!(&reply[..message.len()], &message[..]);
        assert_eq!(&reply[message.len()..], b" back");
        server.await.unwrap();
    });
}

#[test]
fn leftover_bytes_are_opened_first() {
    rt::test(|| async {
        let wire = sealed(Side::Server, &[b"first", b"second", b"third"]);
        // The handshake read the first frame and part of the second.
        let split = 4 + 4 + 5 + 16 + 6;
        let leftover = Bytes::copy_from_slice(&wire[..split]);
        let io = Scripted {
            reads: VecDeque::from([Ok(wire[split..].to_vec())]),
            ..Scripted::default()
        };
        let mut client = AltsIo::new(io, protector(Side::Client, 1024), leftover);
        let mut out = Vec::new();
        client.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"firstsecondthird");
    });
}

#[test]
fn small_reads_and_empty_frames() {
    rt::test(|| async {
        let wire = sealed(Side::Client, &[b"", b"hello", b"", b"", b"world"]);
        // The wire comes three bytes at a time, with waits in between.
        let io = Scripted {
            reads: wire.chunks(3).map(|c| Ok(c.to_vec())).collect(),
            pending_reads: 2,
            ..Scripted::default()
        };
        let mut server = AltsIo::new(io, protector(Side::Server, 1024), Bytes::new());
        // A two-byte buffer: an opened frame is handed out in pieces.
        let mut out = Vec::new();
        let mut buf = [0; 2];
        loop {
            let n = server.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
        assert_eq!(out, b"helloworld");
    });
}

#[test]
fn writes_are_coalesced_until_flush() {
    rt::test(|| async {
        let mut client = AltsIo::new(
            Scripted::default(),
            protector(Side::Client, 1024),
            Bytes::new(),
        );
        for _ in 0..10 {
            assert_eq!(client.write(b"abc").await.unwrap(), 3);
        }
        assert!(
            client.io.written.is_empty(),
            "nothing sealed before the flush"
        );
        client.flush().await.unwrap();
        assert_eq!(client.io.flushes, 1);
        assert_eq!(
            open_written(Side::Client, &client.io.written),
            [&b"abc".repeat(10)[..]]
        );

        // An empty write takes nothing and seals nothing.
        assert_eq!(client.write(b"").await.unwrap(), 0);
        client.flush().await.unwrap();
        assert_eq!(open_written(Side::Client, &client.io.written).len(), 1);
    });
}

#[test]
fn a_full_frame_is_sealed_without_a_flush() {
    rt::test(|| async {
        let mut client = AltsIo::new(
            Scripted::default(),
            protector(Side::Client, 1024),
            Bytes::new(),
        );
        let message = pattern(2500);
        // One write takes at most a frame's room.
        assert_eq!(client.write(&message).await.unwrap(), 1004);
        // The full frame is sealed; the next write sends it first.
        assert!(client.io.written.is_empty());
        assert_eq!(client.write(&message[1004..]).await.unwrap(), 1004);
        assert_eq!(client.io.written.len(), 1028);
        client.write_all(&message[2008..]).await.unwrap();
        client.flush().await.unwrap();
        let frames = open_written(Side::Client, &client.io.written);
        assert_eq!(
            frames.iter().map(Bytes::len).collect::<Vec<_>>(),
            [1004, 1004, 492]
        );
        assert_eq!(frames.concat(), message);
    });
}

#[test]
fn slow_writes_finish_on_flush_and_shutdown() {
    rt::test(|| async {
        let io = Scripted {
            write_limit: Some(7),
            pending_writes: 3,
            ..Scripted::default()
        };
        let mut client = AltsIo::new(io, protector(Side::Client, 1024), Bytes::new());
        let message = pattern(5000);
        client.write_all(&message).await.unwrap();
        client.shutdown().await.unwrap();
        assert!(client.io.shut_down);
        assert_eq!(
            open_written(Side::Client, &client.io.written).concat(),
            message
        );
    });
}

#[test]
fn a_stream_that_takes_nothing_fails() {
    rt::test(|| async {
        let io = Scripted {
            write_zero: true,
            ..Scripted::default()
        };
        let mut client = AltsIo::new(io, protector(Side::Client, 1024), Bytes::new());
        client.write_all(b"data").await.unwrap();
        let err = client.flush().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    });
}

#[test]
fn a_bad_frame_fails_reads_from_then_on() {
    rt::test(|| async {
        let mut wire = sealed(Side::Client, &[b"good", b"tampered"]);
        let last = wire.len() - 1;
        wire[last] ^= 1;
        let io = Scripted {
            reads: VecDeque::from([Ok(wire.to_vec())]),
            ..Scripted::default()
        };
        let mut server = AltsIo::new(io, protector(Side::Server, 1024), Bytes::new());
        let mut buf = [0; 64];
        assert_eq!(server.read(&mut buf).await.unwrap(), 4);
        for _ in 0..2 {
            let err = server.read(&mut buf).await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(err.to_string(), "ALTS frame failed authentication");
        }
    });
}

#[test]
fn the_end_of_the_stream_inside_a_frame_fails() {
    rt::test(|| async {
        let wire = sealed(Side::Client, &[b"cut short"]);
        let io = Scripted {
            reads: VecDeque::from([Ok(wire[..wire.len() - 3].to_vec())]),
            ..Scripted::default()
        };
        let mut server = AltsIo::new(io, protector(Side::Server, 1024), Bytes::new());
        let err = server.read(&mut [0; 64]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    });
}

#[test]
fn read_errors_pass_through() {
    rt::test(|| async {
        let io = Scripted {
            reads: VecDeque::from([Err(io::ErrorKind::ConnectionReset.into())]),
            ..Scripted::default()
        };
        let mut server = AltsIo::new(io, protector(Side::Server, 1024), Bytes::new());
        let err = server.read(&mut [0; 64]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
    });
}

#[test]
fn a_spent_counter_fails_writes_from_then_on() {
    rt::test(|| async {
        let mut sealer = protector(Side::Client, 1024);
        sealer.set_counters(u64::MAX, 0);
        let mut client = AltsIo::new(Scripted::default(), sealer, Bytes::new());
        // Buffered: nothing is sealed yet.
        client.write_all(b"data").await.unwrap();
        let err = client.flush().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            client.write(b"more").await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            client.flush().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            client.shutdown().await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(!client.io.shut_down);

        // Filling a frame seals at once, and fails at once.
        let mut sealer = protector(Side::Client, 1024);
        sealer.set_counters(u64::MAX, 0);
        let mut client = AltsIo::new(Scripted::default(), sealer, Bytes::new());
        let err = client.write(&pattern(1004)).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    });
}
