//! The admin server: `/metrics`, `/live` and `/ready` over HTTP/1.1, on a
//! thread of its own.
#![cfg_attr(
    compio_sim,
    allow(dead_code, unused_imports, reason = "the admin server isn't simulated")
)]

use std::io::{self, BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use grpc_compio::transport::Error;

use super::endpoint::{MetricsEndpoint, MetricsQuery};

/// How long a scraper may take to send its request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest request head read; longer ones are refused.
const MAX_HEAD: usize = 16 * 1024;

/// Starts an admin server on `addr`, serving `endpoint`:
///
/// | Path | Answer |
/// |---|---|
/// | `/metrics` | the metrics in the Prometheus text format; `?name[]=..` selects families, `?per_core=true` keeps one series per core ([`MetricsQuery`]) |
/// | `/live` | 200 while the process runs |
/// | `/ready` | 200 once [`set_ready(true)`](MetricsEndpoint::set_ready), 503 until then |
///
/// `GET` and `HEAD` only (405 otherwise); other paths are 404.
///
/// Nothing is served until this is called: the library never opens a port
/// of its own ([gRFC A38]). It binds only `addr`, so keep it on a
/// loopback or private address (`127.0.0.1:9464`, not `0.0.0.0`) unless
/// the network in front of it is trusted. It runs on one thread of its
/// own, never on a serving core, and answers one request at a time.
///
/// # Errors
///
/// [`Error::Bind`] when `addr` can't be bound, and [`Error::Io`] when the
/// thread can't start. With `--cfg compio_sim`, [`Error::Config`]: the
/// admin server uses a real thread and socket.
///
/// [gRFC A38]: https://github.com/grpc/proposal/blob/master/A38-admin-interface-api.md
pub fn serve_metrics(addr: SocketAddr, endpoint: MetricsEndpoint) -> Result<AdminServer, Error> {
    #[cfg(compio_sim)]
    {
        let _ = (addr, endpoint);
        Err(Error::Config(
            "serve_metrics needs a real thread and socket; it isn't simulated".to_owned(),
        ))
    }
    #[cfg(not(compio_sim))]
    serve_real(addr, endpoint)
}

#[cfg(not(compio_sim))]
fn serve_real(addr: SocketAddr, endpoint: MetricsEndpoint) -> Result<AdminServer, Error> {
    let listener = TcpListener::bind(addr).map_err(|source| Error::Bind { addr, source })?;
    let local_addr = listener.local_addr().map_err(Error::Io)?;
    let stopping = Arc::new(AtomicBool::new(false));
    let thread = {
        let stopping = stopping.clone();
        thread::Builder::new()
            .name("grpc-compio-admin".to_owned())
            .spawn(move || run(&listener, &endpoint, &stopping))
            .map_err(Error::Io)?
    };
    Ok(AdminServer {
        local_addr,
        stopping,
        thread: Some(thread),
    })
}

/// A running admin server, from [`serve_metrics`]. Dropping it stops the
/// server, as [`shutdown`](Self::shutdown) does.
#[derive(Debug)]
pub struct AdminServer {
    local_addr: SocketAddr,
    stopping: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl AdminServer {
    /// The address it listens on.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops the server and waits for its thread; a request being answered
    /// is finished first.
    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        let Some(thread) = self.thread.take() else {
            return;
        };
        self.stopping.store(true, Ordering::SeqCst);
        // Wakes the thread out of `accept`; it sees `stopping` and returns.
        let _ = TcpStream::connect_timeout(&self.local_addr, REQUEST_TIMEOUT);
        let _ = thread.join();
    }
}

impl Drop for AdminServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Accepts and answers until `stopping`.
fn run(listener: &TcpListener, endpoint: &MetricsEndpoint, stopping: &AtomicBool) {
    for stream in listener.incoming() {
        if stopping.load(Ordering::SeqCst) {
            return;
        }
        match stream {
            Ok(stream) => {
                if let Err(error) = answer(stream, endpoint) {
                    // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
                    tracing::debug!(%error, "admin request failed");
                }
            }
            // coverage: unreachable (os: accept fails, such as out of file descriptors)
            Err(error) => tracing::debug!(%error, "admin accept failed"),
        }
    }
}

/// Reads one request from `stream` and answers it.
fn answer(stream: TcpStream, endpoint: &MetricsEndpoint) -> io::Result<()> {
    stream.set_read_timeout(Some(REQUEST_TIMEOUT))?;
    stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
    let mut reader = BufReader::new(stream);
    let request_line = read_head(&mut reader)?;
    let response = respond(&request_line, endpoint);
    let mut stream = reader.into_inner();
    stream.write_all(&response)?;
    stream.flush()
}

/// Reads a request's head from `reader` and returns its request line. The
/// headers don't matter; they are read (up to [`MAX_HEAD`] bytes) so the
/// client sees a clean close.
pub(super) fn read_head(reader: &mut impl BufRead) -> io::Result<String> {
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let mut head = request_line.len();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line)?;
        head += read;
        if read == 0 || line == "\r\n" || line == "\n" || head > MAX_HEAD {
            return Ok(request_line);
        }
    }
}

/// The response to `request_line` (`GET /metrics?x HTTP/1.1`).
pub(super) fn respond(request_line: &str, endpoint: &MetricsEndpoint) -> Vec<u8> {
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return response(400, "text/plain", "bad request\n", true);
    };
    let head_only = method == "HEAD";
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let known = matches!(path, "/metrics" | "/live" | "/ready");
    if !known {
        return response(404, "text/plain", "not found\n", head_only);
    }
    if method != "GET" && !head_only {
        return response(405, "text/plain", "method not allowed\n", false);
    }
    match path {
        "/metrics" => {
            let body = endpoint.render(&MetricsQuery::from_query_string(query));
            response(
                200,
                "text/plain; version=0.0.4; charset=utf-8",
                &body,
                head_only,
            )
        }
        "/live" => response(200, "text/plain", "ok\n", head_only),
        _ if endpoint.is_ready() => response(200, "text/plain", "ready\n", head_only),
        _ => response(503, "text/plain", "not ready\n", head_only),
    }
}

fn response(status: u16, content_type: &str, body: &str, head_only: bool) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Service Unavailable",
    };
    let allow = if status == 405 {
        "Allow: GET, HEAD\r\n"
    } else {
        ""
    };
    let mut out = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{allow}Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    if !head_only {
        out.extend_from_slice(body.as_bytes());
    }
    out
}
