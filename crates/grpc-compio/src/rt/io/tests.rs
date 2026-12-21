use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::Waker;

use super::*;

/// Reads that return a script's results in order, each ready at once or
/// after one pending poll.
/// What each scripted read returns: bytes, the end, or an error.
type Reads = VecDeque<io::Result<Option<Vec<u8>>>>;

/// The script, and the size of the buffer of its own each read was given
/// (`None`: a pool read).
#[derive(Clone, Default)]
struct Script(Rc<RefCell<Reads>>, Rc<RefCell<Vec<Option<usize>>>>);

impl ChunkSource for Script {
    fn read(&self, own: Option<Vec<u8>>) -> ChunkFuture {
        let next = self.0.borrow_mut().pop_front().expect("a scripted read");
        self.1.borrow_mut().push(own.as_ref().map(Vec::capacity));
        // A pool read fills a pool buffer; a read of its own, its buffer.
        let filled = move |bytes: Vec<u8>| match own {
            Some(mut own) => {
                own.extend_from_slice(&bytes);
                let full = own.len() >= own.capacity();
                (Chunk::Owned(own), full)
            }
            None => {
                let full = bytes.len() >= POOL_BUFFER_LEN;
                (Chunk::Owned(bytes), full)
            }
        };
        let mut pending_once = true;
        let mut next = Some(next);
        let mut filled = Some(filled);
        Box::pin(std::future::poll_fn(move |cx| {
            if std::mem::take(&mut pending_once) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let filled = filled.take().unwrap();
            Poll::Ready(next.take().unwrap().map(|bytes| bytes.map(filled)))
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
        let (one, _) = a_server.clone().read_chunk(None).await.unwrap().unwrap();
        assert!(matches!(one, Chunk::Pooled(_)));
        assert_eq!(one.as_ref(), b"one");
        // The pool's one buffer is taken: an own buffer.
        let (two, _) = b_server.clone().read_chunk(None).await.unwrap().unwrap();
        assert!(matches!(two, Chunk::Owned(_)));
        assert_eq!(two.as_ref(), b"two");
        drop(one);
        b.write_all(b"three").await.0.unwrap();
        let (three, _) = b_server.clone().read_chunk(None).await.unwrap().unwrap();
        assert!(matches!(three, Chunk::Pooled(_)));
        assert_eq!(three.as_ref(), b"three");
        drop(three);
        // The end of the stream, through the pool and without it.
        drop(a);
        assert!(a_server.clone().read_chunk(None).await.unwrap().is_none());
        let held = {
            b.write_all(b"x").await.0.unwrap();
            b_server.clone().read_chunk(None).await.unwrap().unwrap()
        };
        drop(b);
        assert!(b_server.clone().read_chunk(None).await.unwrap().is_none());
        drop(held);
    });
}

/// Reads that fill their buffers grow the next read's own buffer, twice as
/// large up to `MAX_READ_LEN`; a consumed one is reused; the first short
/// read goes back to the pool.
#[test]
fn full_reads_grow_the_next_read_and_a_short_one_goes_back_to_the_pool() {
    let script = Script::default();
    script.0.borrow_mut().extend(
        [
            POOL_BUFFER_LEN,
            2 * POOL_BUFFER_LEN,
            4 * POOL_BUFFER_LEN,
            MAX_READ_LEN,
            MAX_READ_LEN,
            100,
            100,
        ]
        .map(|len| Ok(Some(vec![7; len]))),
    );
    let mut reader = PooledReader::new(Box::new(script.clone()));
    let mut ptrs = Vec::new();
    for _ in 0..7 {
        let bytes = fill(&mut reader).unwrap();
        assert!(bytes.iter().all(|&byte| byte == 7));
        if let Some((Chunk::Owned(buffer), _)) = &reader.chunk {
            ptrs.push(buffer.as_ptr());
        }
        reader.consume(bytes.len());
    }
    assert_eq!(
        *script.1.borrow(),
        [
            None,
            Some(2 * POOL_BUFFER_LEN),
            Some(4 * POOL_BUFFER_LEN),
            Some(MAX_READ_LEN),
            Some(MAX_READ_LEN),
            Some(MAX_READ_LEN),
            None,
        ]
    );
    // The reads at `MAX_READ_LEN` reuse one buffer.
    assert_eq!(ptrs[3], ptrs[4]);
    assert_eq!(ptrs[4], ptrs[5]);
    // A short read keeps nothing for later.
    assert!(reader.spare.is_none());
}

#[test]
fn reads_grow_by_doubling_within_bounds() {
    assert_eq!(grown(1), POOL_BUFFER_LEN);
    assert_eq!(grown(POOL_BUFFER_LEN), 2 * POOL_BUFFER_LEN);
    assert_eq!(grown(MAX_READ_LEN), MAX_READ_LEN);
    assert_eq!(grown(usize::MAX), MAX_READ_LEN);
}

/// On a socket: a pool read and a read into a buffer of its own each say
/// whether they filled their buffer.
#[test]
fn socket_reads_say_whether_they_filled_their_buffer() {
    use compio::net::{TcpListener, TcpStream};
    use compio_io::AsyncWriteExt;

    // compio's default pool: buffers of 8 KiB, as `POOL_BUFFER_LEN`.
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let sent: Vec<u8> = (0..20_000u32).map(|i| i as u8).collect();
        client.write_all(sent.clone()).await.0.unwrap();

        let mut got = Vec::new();
        let (first, full) = server.clone().read_chunk(None).await.unwrap().unwrap();
        assert!(matches!(first, Chunk::Pooled(_)));
        assert_eq!((first.as_ref().len(), full), (POOL_BUFFER_LEN, true));
        got.extend_from_slice(first.as_ref());
        let own = Vec::with_capacity(4096);
        let (second, full) = server.clone().read_chunk(Some(own)).await.unwrap().unwrap();
        assert!(matches!(second, Chunk::Owned(_)));
        assert_eq!((second.as_ref().len(), full), (4096, true));
        got.extend_from_slice(second.as_ref());
        // The rest, short of a large buffer.
        while got.len() < sent.len() {
            let own = Vec::with_capacity(MAX_READ_LEN);
            let (rest, full) = server.clone().read_chunk(Some(own)).await.unwrap().unwrap();
            assert!(!full);
            got.extend_from_slice(rest.as_ref());
        }
        assert_eq!(got, sent);
        // The end of the stream, read into a buffer of its own.
        drop(client);
        let own = Vec::with_capacity(MAX_READ_LEN);
        assert!(server.read_chunk(Some(own)).await.unwrap().is_none());
    });
}
