//! A service whose server side each test scripts by hand, as gRPC C++'s slot
//! end-to-end tests do, and a record of what it saw.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use grpc_compio::Status;
use grpc_compio::rt;
use grpc_compio::server::{Call, NamedService, Service};
use http::HeaderMap;

type Handler = dyn Fn(Call) -> Pin<Box<dyn Future<Output = Status>>>;

/// Serves every call of `e2e.Slot` with one function; shielded or not
/// (`Service::is_shielded`).
#[derive(Clone)]
pub struct Script(Rc<Handler>, bool);

impl Script {
    /// The same service, shielded: its handlers run on after their caller.
    pub fn shielded(self) -> Script {
        Script(self.0, true)
    }
}

impl NamedService for Script {
    const NAME: &'static str = "e2e.Slot";
}

impl Service for Script {
    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
        (self.0)(call)
    }

    fn is_shielded(&self) -> bool {
        self.1
    }
}

/// A service that runs `handler` for each call.
pub fn script<F, Fut>(handler: F) -> Script
where
    F: Fn(Call) -> Fut + 'static,
    Fut: Future<Output = Status> + 'static,
{
    Script(Rc::new(move |call| Box::pin(handler(call))), false)
}

/// The path of `method` on the scripted service.
pub fn path(method: &str) -> String {
    format!("/e2e.Slot/{method}")
}

/// How a handler ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// Still running.
    Running,
    /// It returned its status.
    Finished,
    /// Its future was dropped first: the call was cancelled under it.
    Cancelled,
}

/// What the server side of the calls saw.
#[derive(Clone)]
pub struct Seen(Rc<SeenInner>);

pub struct SeenInner {
    pub calls: Cell<usize>,
    pub running: Cell<usize>,
    pub most_running: Cell<usize>,
    pub method: RefCell<String>,
    pub headers: RefCell<HeaderMap>,
    pub messages: RefCell<Vec<Bytes>>,
    pub end: Cell<End>,
}

impl Default for Seen {
    fn default() -> Self {
        Seen(Rc::new(SeenInner {
            calls: Cell::new(0),
            running: Cell::new(0),
            most_running: Cell::new(0),
            method: RefCell::new(String::new()),
            headers: RefCell::new(HeaderMap::new()),
            messages: RefCell::new(Vec::new()),
            end: Cell::new(End::Running),
        }))
    }
}

impl std::ops::Deref for Seen {
    type Target = SeenInner;
    fn deref(&self) -> &SeenInner {
        &self.0
    }
}

impl Seen {
    /// Records the start of `call`; the guard records how it ends.
    pub fn start(&self, call: &Call) -> Guard {
        self.calls.set(self.calls.get() + 1);
        self.running.set(self.running.get() + 1);
        self.most_running
            .set(self.most_running.get().max(self.running.get()));
        *self.method.borrow_mut() = call.path().to_owned();
        *self.headers.borrow_mut() = call.headers().clone();
        self.end.set(End::Running);
        Guard {
            seen: self.clone(),
            finished: false,
        }
    }

    pub fn push(&self, message: Bytes) {
        self.messages.borrow_mut().push(message);
    }

    pub fn messages(&self) -> Vec<Bytes> {
        self.messages.borrow().clone()
    }

    /// Waits up to a few seconds for the handler to end, and says how.
    pub async fn ended(&self) -> End {
        for _ in 0..500 {
            if self.end.get() != End::Running {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        self.end.get()
    }

    /// Waits up to a few seconds for no handler to be running.
    pub async fn idle(&self) {
        for _ in 0..500 {
            if self.running.get() == 0 {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("{} handlers still running", self.running.get());
    }

    /// Waits up to a few seconds for the handler to have read `n` messages.
    pub async fn read(&self, n: usize) {
        for _ in 0..500 {
            if self.messages.borrow().len() >= n {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "the handler read {} of {n} messages",
            self.messages.borrow().len()
        );
    }
}

/// Records, on drop, whether the handler finished or was cancelled.
pub struct Guard {
    seen: Seen,
    finished: bool,
}

impl Guard {
    /// The handler returns `status` normally.
    pub fn finish(mut self, status: Status) -> Status {
        self.finished = true;
        status
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.seen.running.set(self.seen.running.get() - 1);
        self.seen.end.set(if self.finished {
            End::Finished
        } else {
            End::Cancelled
        });
    }
}

/// `len` bytes that look random, the same for the same `seed`.
pub fn random(len: usize, seed: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(len);
    let mut x = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.put_u8((x >> 24) as u8);
    }
    out.freeze()
}

/// Waits forever.
pub async fn forever() {
    std::future::pending::<()>().await;
}

/// Sends `data` on `tx` as the window allows, then ends the request if
/// `end`. Gives up quietly if the stream goes.
pub async fn send_body(tx: &mut h2::SendStream<Bytes>, mut data: Bytes, end: bool) {
    while !data.is_empty() {
        tx.reserve_capacity(data.len());
        let n = match std::future::poll_fn(|cx| tx.poll_capacity(cx)).await {
            Some(Ok(n)) => n,
            _ => return,
        };
        let n = n.min(data.len());
        if n == 0 {
            continue;
        }
        if tx.send_data(data.split_to(n), false).is_err() {
            return;
        }
    }
    if end {
        let _ = tx.send_data(Bytes::new(), true);
    }
}

/// Starts a call of `req` on `h2` without sending any of its body.
pub async fn open(
    h2: &h2::client::SendRequest<Bytes>,
    req: http::Request<()>,
) -> (h2::client::ResponseFuture, h2::SendStream<Bytes>) {
    let mut send = h2.clone().ready().await.unwrap();
    send.send_request(req, false).unwrap()
}

/// Reads the next whole message of `body`, or `None` at its end.
pub async fn next_message(body: &mut h2::RecvStream, buf: &mut BytesMut) -> Option<Bytes> {
    loop {
        if buf.len() >= 5 {
            let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
            if buf.len() >= 5 + len {
                let mut msg = buf.split_to(5 + len);
                return Some(msg.split_off(5).freeze());
            }
        }
        let chunk = body.data().await?.unwrap();
        let _ = body.flow_control().release_capacity(chunk.len());
        buf.put(chunk);
    }
}
