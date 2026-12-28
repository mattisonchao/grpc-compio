//! Helpers shared by the end-to-end tests: starting a server, a raw h2
//! client, and framing.
#![allow(dead_code)]

pub mod manual;
pub mod placements;
pub mod script;

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};

use bytes::{BufMut, Bytes, BytesMut};
use grpc_compio::codec::message_prefix;
use grpc_compio::rt;
use grpc_compio::server::{
    IntoServer, Listener, ListenerOptions, NamedService, Router, Server, Service, SlotContext,
    Slots, SlotsHandle,
};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status};
use http::{HeaderMap, Request};

/// A one-shot signal, for shutting a server down.
#[derive(Clone, Default)]
pub struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    pub fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    pub async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

/// A running test server.
pub struct Running {
    pub addr: SocketAddr,
    pub stop: Trigger,
    pub serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    /// Shuts the server down and waits for it.
    pub async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

/// Starts `server` serving `service` on a free port.
pub async fn start<S: NamedService + Service>(service: S, server: Server) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    start_on(listener, service, server)
}

/// Starts `server` serving `service` on `listener`, such as one on a
/// [`HeldPort`] the test restarts its server on.
pub fn start_on<S: NamedService + Service>(
    listener: Listener,
    service: S,
    server: Server,
) -> Running {
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server;
    let router = server.add_service(service);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        stop,
        serving,
    }
}

/// Starts `count` slots with the server `make` makes on each, all on one free
/// port: the slots, once they serve, and the port.
pub async fn on_slots<T, K>(
    count: usize,
    make: impl Fn(SlotContext, Server) -> T + Send + Sync + 'static,
) -> (SlotsHandle, SocketAddr)
where
    T: IntoServer<K>,
{
    let any = "127.0.0.1:0".parse().unwrap();
    let handle = Slots::new("slot", count)
        .add_server(move |slot| make(slot, Server::builder().listen(any)))
        .serve();
    handle.ready().await.unwrap();
    let addr = handle.local_addrs()[0];
    (handle, addr)
}

/// As [`on_slots`], each slot on a port of its own, so a test picks the slot
/// that accepts by the port it dials.
pub async fn on_own_ports(
    count: usize,
    make: impl Fn(&SlotContext) -> Router + Send + Sync + 'static,
) -> (SlotsHandle, Vec<SocketAddr>) {
    let (sender, bound) = std::sync::mpsc::channel();
    let make = std::sync::Arc::new(make);
    let handle = Slots::new("slot", count)
        .add_server(move |slot| {
            let (make, sender) = (make.clone(), sender.clone());
            async move {
                let any = "127.0.0.1:0".parse().unwrap();
                let listener = Listener::bind(any, ListenerOptions::new()).await?;
                sender.send((slot.id(), listener.local_addr()?))?;
                Ok(make(&slot).listener(listener))
            }
        })
        .serve();
    handle.ready().await.unwrap();
    let mut addrs: Vec<_> = bound.try_iter().collect();
    addrs.sort_unstable();
    (handle, addrs.into_iter().map(|(_, addr)| addr).collect())
}

/// Shuts the slots down and waits for them.
pub async fn stop_slots<M, N>(handle: SlotsHandle<M, N>) {
    handle.shutdown();
    handle.await.unwrap();
}

/// Binds `addr`, a port this test had (a server it stopped, or a port it
/// found free and let go): waits up to 5 s while the port is in use. Tests
/// run in parallel, and the kernel hands a freed ephemeral port to the next
/// outgoing connection, so another test can hold it for a moment. Our
/// listener sets SO_REUSEADDR, so connections in TIME_WAIT never block it.
pub async fn rebind(addr: SocketAddr) -> Listener {
    rebind_with(addr, ListenerOptions::new).await
}

/// As [`rebind`], with the options `options` makes (once per attempt).
pub async fn rebind_with(addr: SocketAddr, options: impl Fn() -> ListenerOptions) -> Listener {
    let until = rt::now() + std::time::Duration::from_secs(5);
    loop {
        match Listener::bind(addr, options()).await {
            Ok(listener) => return listener,
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && rt::now() < until => {
                rt::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(e) => panic!("binding {addr}: {e}"),
        }
    }
}

/// A loopback address on a port the system gives no one: below the
/// ephemeral range (from 32768 on Linux by default, 49152 on macOS; some
/// hosts lower it, to 15000 say), from which port 0 and outgoing
/// connections take theirs. For a server that binds an address it is
/// given: one that waits for a held port would otherwise wait out another
/// test's socket on it. Each call takes another port of this process's
/// share, free for TCP and UDP when it was checked.
pub fn unassigned_addr() -> SocketAddr {
    use std::sync::atomic::{AtomicU16, Ordering};

    static NEXT: AtomicU16 = AtomicU16::new(0);
    // A share of the range for each process, so the test binaries of
    // different runs on one machine rarely meet.
    let base = 10_000 + u16::try_from(std::process::id() % 2_500).unwrap();
    for _ in 0..2_500 {
        let port = base + NEXT.fetch_add(1, Ordering::Relaxed) % 2_500;
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        if std::net::TcpListener::bind(addr).is_ok() && std::net::UdpSocket::bind(addr).is_ok() {
            return addr;
        }
    }
    panic!("no free port below the ephemeral range");
}

/// A loopback port a test keeps for its whole run, so it can count on
/// nothing listening there, and start (or restart) its own server there,
/// without another test taking the port in between: a port picked and then
/// freed was bound again by a concurrent test, whose server then answered
/// this test's calls (#138, and `wait_for_ready_waits_for_the_server`).
///
/// On Linux a socket bound with `SO_REUSEPORT` and `SO_REUSEADDR` that never
/// listens holds the port: dials to it are refused while no server listens,
/// servers made with [`HeldPort::listener`] (which sets the options too) or
/// on `Slots` serve next to it, and no other test's port-0 bind gets it. Elsewhere (a bound socket that doesn't
/// listen doesn't refuse a dial there) the port is freed, as before. On
/// compio-sim each run's ports are its own.
pub struct HeldPort {
    pub addr: SocketAddr,
    #[cfg(not(compio_sim))]
    _holder: Option<socket2::Socket>,
}

impl HeldPort {
    pub async fn new() -> Self {
        #[cfg(not(compio_sim))]
        {
            use socket2::{Domain, Socket, Type};
            let holder = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
            holder.set_reuse_port(true).unwrap();
            // Slots check a port asked for with a bind that has only this.
            holder.set_reuse_address(true).unwrap();
            holder
                .bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())
                .unwrap();
            let addr = holder.local_addr().unwrap().as_socket().unwrap();
            HeldPort {
                addr,
                _holder: cfg!(target_os = "linux").then_some(holder),
            }
        }
        #[cfg(compio_sim)]
        {
            let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                .await
                .unwrap();
            HeldPort {
                addr: listener.local_addr().unwrap(),
            }
        }
    }

    /// A listener on the held port.
    pub async fn listener(&self) -> Listener {
        rebind_with(self.addr, || ListenerOptions::new().reuse_port(true)).await
    }
}

/// `message` after its gRPC prefix.
pub fn framed(message: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_slice(&message_prefix(message.len()).unwrap());
    out.put_slice(message);
    out.freeze()
}

/// A protobuf message, framed.
pub fn framed_msg<M: prost::Message>(msg: &M) -> Bytes {
    framed(&msg.encode_to_vec())
}

/// Opens an h2 connection to `addr` and drives it on its own task.
pub async fn connect(addr: SocketAddr) -> h2::client::SendRequest<Bytes> {
    let io = rt::TcpStream::connect(addr).await.unwrap();
    let (send, conn) = h2::client::handshake(io).await.unwrap();
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    send
}

/// A gRPC request head for `path`, with extra headers.
pub fn request(path: &str, extra: &[(&str, &str)]) -> Request<()> {
    let mut req = Request::builder()
        .method("POST")
        .uri(format!("http://test{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    req.body(()).unwrap()
}

/// A whole response.
pub struct Answer {
    pub status: u16,
    pub headers: HeaderMap,
    pub data: Bytes,
    pub trailers: Option<HeaderMap>,
}

impl Answer {
    /// The headers that carry the gRPC status.
    pub fn grpc(&self) -> &HeaderMap {
        self.trailers.as_ref().unwrap_or(&self.headers)
    }

    pub fn status(&self) -> Status {
        Status::from_header_map(self.grpc()).expect("a grpc-status")
    }

    pub fn code(&self) -> Code {
        self.status().code()
    }

    /// The response messages, without their prefixes.
    pub fn messages(&self) -> Vec<Bytes> {
        let mut out = Vec::new();
        let mut data = self.data.clone();
        while !data.is_empty() {
            let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
            out.push(data.slice(5..5 + len));
            data = data.slice(5 + len..);
        }
        out
    }

    pub fn decoded<M: prost::Message + Default>(&self) -> Vec<M> {
        self.messages()
            .into_iter()
            .map(|m| M::decode(m).unwrap())
            .collect()
    }
}

/// Reads a whole response.
pub async fn read_answer(response: h2::client::ResponseFuture) -> Answer {
    let response = response.await.unwrap();
    let (parts, mut body) = response.into_parts();
    let mut data = BytesMut::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.unwrap();
        let _ = body.flow_control().release_capacity(chunk.len());
        data.put(chunk);
    }
    let trailers = body.trailers().await.unwrap();
    Answer {
        status: parts.status.as_u16(),
        headers: parts.headers,
        data: data.freeze(),
        trailers,
    }
}

/// Sends one call with `body` as its whole request and reads the answer.
pub async fn call(
    send: &mut h2::client::SendRequest<Bytes>,
    req: Request<()>,
    body: Bytes,
) -> Answer {
    let mut send = send.clone().ready().await.unwrap();
    let (response, mut stream) = send.send_request(req, false).unwrap();
    stream.send_data(body, true).unwrap();
    read_answer(response).await
}

/// An address that refuses connections for as long as this value lives.
///
/// On compio on Linux it is a loopback port held by a socket that is bound
/// but never listens: no other process can take the port, and Linux refuses
/// a dial to it with `ECONNREFUSED` every time. (Binding a listener and
/// dropping it frees the port, which another process on a busy machine can
/// grab.) Other systems, macOS among them, drop a dial to a bound socket that
/// doesn't listen, so the dial times out; there the port is freed instead.
/// `sim_ip` is unused (it named a host of the built-in simulator, now gone).
pub struct Refusing {
    pub addr: SocketAddr,
    _held: Option<socket2::Socket>,
}

impl Refusing {
    pub fn new(sim_ip: &str) -> Self {
        {
            let _ = sim_ip;
            let socket =
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
            socket
                .bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
                .unwrap();
            let addr = socket.local_addr().unwrap().as_socket().unwrap();
            // Only Linux refuses a dial to a bound socket that doesn't listen.
            let held = cfg!(target_os = "linux").then_some(socket);
            Refusing { addr, _held: held }
        }
    }

    /// Frees the address, so a server can bind it.
    pub fn release(self) {}
}

/// Runs the future `make` makes on another thread with its own runtime, and
/// returns its output, while this one keeps running.
pub async fn on_another_thread<T, Fut>(make: impl FnOnce() -> Fut + Send + 'static) -> T
where
    T: Send + 'static,
    Fut: Future<Output = T> + 'static,
{
    let thread = std::thread::spawn(move || rt::block_on(make()));
    while !thread.is_finished() {
        rt::sleep(std::time::Duration::from_millis(5)).await;
    }
    thread.join().expect("the other thread panicked")
}

/// `std::fs` on the real machine's disk, for files a test shares with the
/// library's host-side file I/O (key logs, certificate files).
pub mod real_fs {
    use std::io;
    use std::path::Path;

    use grpc_compio::rt::on_the_real_disk;

    pub fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
        on_the_real_disk(|| std::fs::read(path))
    }

    pub fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
        on_the_real_disk(|| std::fs::read_to_string(path))
    }

    pub fn write(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> io::Result<()> {
        on_the_real_disk(|| std::fs::write(path, contents))
    }

    pub fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
        on_the_real_disk(|| std::fs::rename(from, to))
    }

    pub fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
        on_the_real_disk(|| std::fs::remove_file(path))
    }

    pub fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
        on_the_real_disk(|| std::fs::create_dir_all(path))
    }

    pub fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
        on_the_real_disk(|| std::fs::remove_dir_all(path))
    }

    pub fn exists(path: impl AsRef<Path>) -> bool {
        on_the_real_disk(|| path.as_ref().exists())
    }
}
