use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::Waker;

use super::*;

/// Reads that return a script's results in order, each ready at once or
/// after one pending poll.
/// What each scripted read returns: bytes, the end, or an error.
type Reads = VecDeque<io::Result<Option<Vec<u8>>>>;

#[derive(Clone, Default)]
struct Script(Rc<RefCell<Reads>>);

impl ChunkSource for Script {
    fn read(&self) -> ChunkFuture {
        let next = self.0.borrow_mut().pop_front().expect("a scripted read");
        let mut pending_once = true;
        let mut next = Some(next);
        Box::pin(std::future::poll_fn(move |cx| {
            if std::mem::take(&mut pending_once) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(next.take().unwrap().map(|bytes| bytes.map(Chunk::Owned)))
        }))
    }
}

fn fill(reader: &mut PooledReader) -> io::Result<Vec<u8>> {
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(bytes) = reader.poll_fill_buf(&mut cx) {
            return bytes.map(<[u8]>::to_vec);
        }
    }
}

#[test]
fn reads_chunks_in_order_and_consumes_in_parts() {
    let script = Script::default();
    script.0.borrow_mut().extend([
        Ok(Some(b"hello".to_vec())),
        Ok(Some(b"!".to_vec())),
        Ok(None),
    ]);
    let mut reader = PooledReader::new(Box::new(script.clone()));
    assert_eq!(fill(&mut reader).unwrap(), b"hello");
    reader.consume(2);
    // No new read while bytes are left.
    assert_eq!(fill(&mut reader).unwrap(), b"llo");
    assert_eq!(script.0.borrow().len(), 2);
    reader.consume(3);
    assert_eq!(fill(&mut reader).unwrap(), b"!");
    reader.consume(1);
    // The end of the stream, for good: no more reads.
    assert_eq!(fill(&mut reader).unwrap(), b"");
    assert_eq!(fill(&mut reader).unwrap(), b"");
    assert!(script.0.borrow().is_empty());
    // Consuming with nothing buffered does nothing.
    reader.consume(5);
}

#[test]
fn errors_pass_through_and_the_next_read_starts_fresh() {
    let script = Script::default();
    script.0.borrow_mut().extend([
        Err(io::ErrorKind::ConnectionReset.into()),
        Ok(Some(b"x".to_vec())),
    ]);
    let mut reader = PooledReader::new(Box::new(script));
    assert_eq!(
        fill(&mut reader).unwrap_err().kind(),
        io::ErrorKind::ConnectionReset
    );
    assert_eq!(fill(&mut reader).unwrap(), b"x");
}

#[test]
fn chunks_read_as_slices() {
    assert_eq!(Chunk::Owned(b"ab".to_vec()).as_ref(), b"ab");
}

#[test]
fn no_pooled_reads_outside_a_runtime() {
    assert!(!pooled_reads());
}

/// On the polling driver, connections keep a read buffer of their own,
/// and bytes go both ways through it.
#[cfg(target_os = "linux")]
#[test]
fn the_polling_driver_reads_into_a_buffer_of_its_own() {
    use compio::net::{TcpListener, TcpStream};
    use compio_io::{AsyncReadExt, AsyncWriteExt};

    let mut proactor = compio::driver::ProactorBuilder::new();
    proactor.driver_type(compio::driver::DriverType::Poll);
    let runtime = compio::runtime::Runtime::builder()
        .with_proactor(proactor)
        .build()
        .unwrap();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut io = SocketIo::new(server, None);
        assert!(!io.is_pooled());
        assert!(format!("{io:?}").contains("Buffered"));
        client.write_all(b"ping").await.0.unwrap();
        let got = std::future::poll_fn(|cx| io.poll_fill_buf(cx).map_ok(<[u8]>::to_vec))
            .await
            .unwrap();
        assert_eq!(got, b"ping");
        io.consume(got.len());
        std::future::poll_fn(|cx| io.poll_write(cx, b"pong"))
            .await
            .unwrap();
        std::future::poll_fn(|cx| io.poll_flush(cx)).await.unwrap();
        let (n, reply) = client.read_exact(Vec::with_capacity(4)).await.into();
        n.unwrap();
        assert_eq!(reply, b"pong");
        std::future::poll_fn(|cx| io.poll_close(cx)).await.unwrap();
    });
}

/// On a runtime whose pool has one buffer: a read while another holds
/// it gets a buffer of its own, and the next read after it's back
/// takes it again.
#[test]
fn falls_back_to_an_own_buffer_when_the_pool_is_empty() {
    use compio::net::{TcpListener, TcpStream};
    use compio_io::AsyncWriteExt;

    let mut proactor = compio::driver::ProactorBuilder::new();
    proactor.buffer_pool_size(std::num::NonZero::new(1).unwrap());
    let runtime = compio::runtime::Runtime::builder()
        .with_proactor(proactor)
        .build()
        .unwrap();
    runtime.block_on(async {
        let io_uring = compio::runtime::Runtime::with_current(|rt| {
            rt.driver_type() == compio::driver::DriverType::IoUring
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut a = TcpStream::connect(addr).await.unwrap();
        let (a_server, _) = listener.accept().await.unwrap();
        let mut b = TcpStream::connect(addr).await.unwrap();
        let (b_server, _) = listener.accept().await.unwrap();
        assert_eq!(SocketIo::new(a_server.clone(), None).is_pooled(), io_uring);

        a.write_all(b"one").await.0.unwrap();
        b.write_all(b"two").await.0.unwrap();
        let one = a_server.clone().read_chunk().await.unwrap().unwrap();
        assert!(matches!(one, Chunk::Pooled(_)));
        assert_eq!(one.as_ref(), b"one");
        // The pool's one buffer is taken: an own buffer.
        let two = b_server.clone().read_chunk().await.unwrap().unwrap();
        assert!(matches!(two, Chunk::Owned(_)));
        assert_eq!(two.as_ref(), b"two");
        drop(one);
        b.write_all(b"three").await.0.unwrap();
        let three = b_server.clone().read_chunk().await.unwrap().unwrap();
        assert!(matches!(three, Chunk::Pooled(_)));
        assert_eq!(three.as_ref(), b"three");
        drop(three);
        // The end of the stream, through the pool and without it.
        drop(a);
        assert!(a_server.clone().read_chunk().await.unwrap().is_none());
        let held = {
            b.write_all(b"x").await.0.unwrap();
            b_server.clone().read_chunk().await.unwrap().unwrap()
        };
        drop(b);
        assert!(b_server.clone().read_chunk().await.unwrap().is_none());
        drop(held);
    });
}
