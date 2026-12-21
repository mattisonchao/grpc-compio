use std::cell::RefCell;
use std::task::Waker;

use super::*;

/// A sender that records what it was given and finishes each send, and
/// releases each buffer, only when the test says so.
#[derive(Clone, Default)]
struct Fake(Rc<RefCell<FakeState>>);

#[derive(Default)]
struct FakeState {
    sent: Vec<Bytes>,
    /// Sends finished so far, and their result.
    finished: usize,
    fail: bool,
    /// Buffers released so far.
    released: usize,
}

impl ZeroCopySender for Fake {
    fn send(&self, bytes: Bytes) -> Sending {
        let index = {
            let mut state = self.0.borrow_mut();
            state.sent.push(bytes);
            state.sent.len()
        };
        let state = self.0.clone();
        Box::pin(std::future::poll_fn(move |_| {
            let s = state.borrow();
            if s.finished < index {
                return Poll::Pending;
            }
            if s.fail {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            let state = state.clone();
            let release: Release = Box::pin(std::future::poll_fn(move |_| {
                if state.borrow().released >= index {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }));
            Poll::Ready(Ok(vec![release]))
        }))
    }
}

fn cx() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

#[test]
fn only_large_writes_go_zero_copy() {
    let w = ZeroCopyWriter::new(16, Box::new(Fake::default()));
    assert!(!w.takes(15));
    assert!(w.takes(16));
    assert!(w.takes(1 << 20));
}

#[test]
fn the_next_write_waits_for_the_send_in_flight() {
    let fake = Fake::default();
    let mut w = ZeroCopyWriter::new(4, Box::new(fake.clone()));
    assert!(w.poll_sent(&mut cx()).is_ready());
    w.start(b"abcdef");
    assert_eq!(fake.0.borrow().sent, [Bytes::from_static(b"abcdef")]);
    // Not with the kernel yet: anything else waits.
    assert!(w.poll_sent(&mut cx()).is_pending());
    fake.0.borrow_mut().finished = 1;
    assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
    // Sent, its buffer still held.
    assert_eq!(w.releasing.len(), 1);
    fake.0.borrow_mut().released = 1;
    assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
    assert!(w.releasing.is_empty());
}

#[test]
fn a_failed_send_fails_the_next_write() {
    let fake = Fake::default();
    let mut w = ZeroCopyWriter::new(1, Box::new(fake.clone()));
    w.start(b"x");
    {
        let mut s = fake.0.borrow_mut();
        s.finished = 1;
        s.fail = true;
    }
    match w.poll_sent(&mut cx()) {
        Poll::Ready(Err(e)) => assert_eq!(e.kind(), io::ErrorKind::BrokenPipe),
        other => panic!("expected the send's error, got {other:?}"),
    }
    // Reported once; the writer is idle again.
    assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
}

#[test]
fn at_most_max_releasing_buffers_are_held() {
    let fake = Fake::default();
    let mut w = ZeroCopyWriter::new(1, Box::new(fake.clone()));
    for i in 0..MAX_RELEASING {
        assert!(w.poll_room(&mut cx()).is_ready());
        w.start(b"x");
        fake.0.borrow_mut().finished = i + 1;
        assert!(matches!(w.poll_sent(&mut cx()), Poll::Ready(Ok(()))));
    }
    assert_eq!(w.releasing.len(), MAX_RELEASING);
    // Full: the next large write waits for the oldest buffer.
    assert!(w.poll_room(&mut cx()).is_pending());
    fake.0.borrow_mut().released = 1;
    assert!(w.poll_room(&mut cx()).is_ready());
    assert_eq!(w.releasing.len(), MAX_RELEASING - 1);
}

#[test]
fn unsupported_errors_are_recognized() {
    assert!(send_zc_unsupported(&io::Error::from_raw_os_error(
        libc::EINVAL
    )));
    assert!(send_zc_unsupported(&io::Error::from_raw_os_error(
        libc::EOPNOTSUPP
    )));
    assert!(!send_zc_unsupported(&io::Error::from_raw_os_error(
        libc::EPIPE
    )));
    assert!(!send_zc_unsupported(&io::ErrorKind::Other.into()));
}

/// Real sockets: the bytes arrive whole and in order, large and small
/// writes mixed, and the kernel releases every buffer.
#[test]
fn tcp_sender_delivers_everything() {
    use compio::net::{TcpListener, TcpStream};
    use compio_io::AsyncReadExt;

    super::super::block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        let sender = TcpSender::new(client);
        let payload: Vec<u8> = (0..(1 << 20)).map(|i| (i % 251) as u8).collect();
        let reading = compio::runtime::spawn(async move {
            let (read, got) = server.read_exact(Vec::with_capacity(1 << 20)).await.into();
            read.unwrap();
            got
        });
        let releases = sender.send(Bytes::from(payload.clone())).await.unwrap();
        assert!(!releases.is_empty());
        assert_eq!(reading.await.unwrap(), payload);
        for release in releases {
            release.await;
        }
        // After the kernel turns SEND_ZC down, sends are ordinary.
        sender.zerocopy.set(false);
        assert!(
            sender
                .send(Bytes::from_static(b"x"))
                .await
                .unwrap()
                .is_empty()
        );
    });
}
