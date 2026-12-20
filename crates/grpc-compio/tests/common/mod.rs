//! Helpers shared by the end-to-end tests: starting a server, a raw h2
//! client, and framing.
#![allow(dead_code)]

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
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::server::{NamedService, Service};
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
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server;
    let router = server.add_service(service);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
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
/// On compio-sim it is a loopback port nothing binds, which refuses a dial.
pub struct Refusing {
    pub addr: SocketAddr,
    #[cfg(not(compio_sim))]
    _held: Option<socket2::Socket>,
}

impl Refusing {
    pub fn new(sim_ip: &str) -> Self {
        #[cfg(compio_sim)]
        {
            let _ = sim_ip;
            // Below compio-sim's ephemeral ports (32768 on), from the run's
            // generator, so no socket of the test takes it by chance.
            let port = 20_000 + compio_sim::rand::below(10_000) as u16;
            Refusing {
                addr: SocketAddr::from(([127, 0, 0, 1], port)),
            }
        }
        #[cfg(not(compio_sim))]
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

/// A future that runs once, in a process of its own on a machine of the
/// simulated cluster (`--cfg compio_sim` only).
#[cfg(compio_sim)]
pub struct Host<T> {
    pub process: compio_sim::process::Process,
    output: Rc<RefCell<(Option<T>, Option<Waker>)>>,
}

/// Starts `future` on a new machine named `name`. A restart of its process
/// does not run it again.
#[cfg(compio_sim)]
pub fn on_host<T: 'static>(name: &str, future: impl Future<Output = T> + 'static) -> Host<T> {
    on_process(compio_sim::process::Builder::new(name), future)
}

/// Starts `future` in a new process named `name` on `machine`.
#[cfg(compio_sim)]
pub fn on_machine<T: 'static>(
    machine: compio_sim::machine::Machine,
    name: &str,
    future: impl Future<Output = T> + 'static,
) -> Host<T> {
    on_process(
        compio_sim::process::Builder::new(name).machine(machine),
        future,
    )
}

/// Starts `future` on core 0 of the process `process` describes.
#[cfg(compio_sim)]
pub fn on_process<T: 'static>(
    process: compio_sim::process::Builder,
    future: impl Future<Output = T> + 'static,
) -> Host<T> {
    let output = Rc::new(RefCell::new((None, None::<Waker>)));
    let future = RefCell::new(Some(future));
    let process = process.spawn({
        let output = output.clone();
        move || {
            let future = future.borrow_mut().take();
            let output = output.clone();
            async move {
                if let Some(future) = future {
                    let value = future.await;
                    let mut output = output.borrow_mut();
                    output.0 = Some(value);
                    if let Some(waker) = output.1.take() {
                        waker.wake();
                    }
                }
            }
        }
    });
    Host { process, output }
}

/// Starts a process named `name` with a core per future in `cores`, and
/// runs `cores[k]` on core K. Its output is ready once every core's future
/// has finished.
#[cfg(compio_sim)]
pub fn on_cores<F: Future<Output = ()> + 'static>(name: &str, cores: Vec<F>) -> Host<()> {
    let process = compio_sim::process::Builder::new(name).cores(cores.len());
    on_process(process, async move {
        let running: Vec<_> = cores
            .into_iter()
            .enumerate()
            .map(|(core, future)| compio_sim::process::spawn_on_core(core, future))
            .collect();
        for core in running {
            core.await.unwrap();
        }
    })
}

/// Runs `body` where `cores` cores can start: as it is on compio, where
/// each core is a thread, and on core 0 of a process with `cores` cores
/// under compio-sim, which `serve_per_core` and friends start theirs on.
pub async fn with_cores<T: 'static>(cores: usize, body: impl Future<Output = T> + 'static) -> T {
    #[cfg(not(compio_sim))]
    {
        let _ = cores;
        body.await
    }
    #[cfg(compio_sim)]
    on_process(
        compio_sim::process::Builder::new("cores").cores(cores),
        body,
    )
    .join()
    .await
}

/// Runs `body` where [`on_another_core`] has another core (see
/// [`with_cores`]).
pub async fn with_another_core<T: 'static>(body: impl Future<Output = T> + 'static) -> T {
    with_cores(2, body).await
}

/// Runs the future `make` makes on another core and returns its output,
/// while this core keeps running: on a new thread with its own runtime, or
/// under compio-sim on core 1 of this process (see [`with_another_core`]).
pub async fn on_another_core<T, Fut>(make: impl FnOnce() -> Fut + Send + 'static) -> T
where
    T: Send + 'static,
    Fut: Future<Output = T> + 'static,
{
    #[cfg(not(compio_sim))]
    {
        let thread = std::thread::spawn(move || rt::block_on(make()));
        while !thread.is_finished() {
            rt::sleep(std::time::Duration::from_millis(5)).await;
        }
        thread.join().expect("the other core's thread panicked")
    }
    #[cfg(compio_sim)]
    compio_sim::process::spawn_on_core(1, make())
        .await
        .expect("the other core's task ended")
}

#[cfg(compio_sim)]
impl<T> Host<T> {
    /// The machine the future runs on.
    pub fn machine(&self) -> compio_sim::machine::Machine {
        self.process.machine()
    }

    /// The address of that machine.
    pub fn ip(&self) -> std::net::IpAddr {
        self.machine().ip()
    }

    /// Waits for the future's output.
    pub async fn join(self) -> T {
        poll_fn(|cx| {
            let mut output = self.output.borrow_mut();
            match output.0.take() {
                Some(value) => Poll::Ready(value),
                None => {
                    output.1 = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// A test whose simulation `configure` sets up first (`--cfg compio_sim`
/// only).
#[cfg(compio_sim)]
struct Configured<C, F>(C, F);

#[cfg(compio_sim)]
impl<C, F, Fut> compio_sim::runner::Test for Configured<C, F>
where
    C: Fn(&mut compio_sim::Builder),
    F: Fn() -> Fut,
    Fut: Future<Output = ()>,
{
    fn configure(&self, builder: &mut compio_sim::Builder) {
        (self.0)(builder);
    }

    fn run(&self, sim: &mut compio_sim::Sim) -> Result<(), compio_sim::Error> {
        sim.block_on(async {
            // As rt::test does: h3's fastrand follows the run.
            fastrand::seed(compio_sim::rand::u64());
            (self.1)().await;
        })
    }
}

/// Runs `body` on every seed, as `rt::test` does, in a simulation that
/// `configure` sets up (a longer time limit, a connect timeout, short
/// reads). `name` names the test in the replay hint.
#[cfg(compio_sim)]
pub fn test_with<Fut: Future<Output = ()>>(
    name: &str,
    configure: impl Fn(&mut compio_sim::Builder) + Sync,
    body: impl Fn() -> Fut + Sync,
) {
    compio_sim::runner::Config::from_env().run_test(name, &Configured(configure, body));
}

/// `std::fs` on the real machine's disk, for files a test shares with the
/// library's host-side file I/O (key logs, certificate files): under
/// compio-sim these run outside the simulation, as the library's do (see
/// `rt::on_the_real_disk`).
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
