//! A fake HTTP server: records each request and answers it from a closure.

use std::cell::RefCell;
use std::ffi::OsString;
use std::path::PathBuf;
use std::rc::Rc;

use grpc_compio::rt;
use http::Uri;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A request the fake got.
#[derive(Debug, Clone)]
pub(crate) struct Recorded {
    pub(crate) method: String,
    pub(crate) path: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: String,
}

impl Recorded {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

type Respond = dyn Fn(&Recorded) -> Option<Vec<u8>>;

/// A running fake. Dropping it stops it.
pub(crate) struct FakeServer {
    uri: Uri,
    requests: Rc<RefCell<Vec<Recorded>>>,
    _serving: rt::JoinHandle<()>,
}

impl FakeServer {
    /// A fake answering each request with `respond`'s bytes; `None` holds
    /// the connection open without answering.
    pub(crate) async fn start(respond: impl Fn(&Recorded) -> Option<Vec<u8>> + 'static) -> Self {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Rc::new(RefCell::new(Vec::new()));
        let respond: Rc<Respond> = Rc::new(respond);
        let serving = {
            let requests = requests.clone();
            rt::spawn(async move {
                let mut connections = Vec::new();
                loop {
                    let (stream, peer) = match listener.accept().await {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            // #209: shown only when the test fails.
                            eprintln!("fake {addr}: accept failed, stopping: {error}");
                            return;
                        }
                    };
                    eprintln!("fake {addr}: accepted {peer}");
                    let requests = requests.clone();
                    let respond = respond.clone();
                    connections.push(rt::spawn(async move {
                        serve(stream, peer, &requests, &*respond).await;
                    }));
                }
            })
        };
        FakeServer {
            uri: format!("http://{addr}").parse().unwrap(),
            requests,
            _serving: serving,
        }
    }

    /// A fake answering every request with `status` and `body` (JSON).
    pub(crate) async fn json(status: u16, body: &'static str) -> Self {
        Self::start(move |_| Some(reply(status, &[("Content-Type", "application/json")], body)))
            .await
    }

    pub(crate) fn uri(&self) -> Uri {
        self.uri.clone()
    }

    pub(crate) fn requests(&self) -> Vec<Recorded> {
        self.requests.borrow().clone()
    }
}

async fn serve(
    mut stream: rt::TcpStream,
    peer: std::net::SocketAddr,
    requests: &RefCell<Vec<Recorded>>,
    respond: &Respond,
) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let recorded = loop {
        // #209: why a connection closes without an answer, shown only when
        // the test fails.
        let n = match stream.read(&mut chunk).await {
            Ok(0) => {
                eprintln!(
                    "fake: {peer} closed after {} bytes, before a whole request",
                    buf.len()
                );
                return;
            }
            Ok(n) => n,
            Err(error) => {
                eprintln!(
                    "fake: reading from {peer} failed after {} bytes: {error}",
                    buf.len()
                );
                return;
            }
        };
        buf.extend_from_slice(&chunk[..n]);
        let mut headers = [httparse::EMPTY_HEADER; 32];
        let mut request = httparse::Request::new(&mut headers);
        let Ok(httparse::Status::Complete(head)) = request.parse(&buf) else {
            continue;
        };
        let headers: Vec<(String, String)> = request
            .headers
            .iter()
            .map(|h| {
                (
                    h.name.to_owned(),
                    String::from_utf8_lossy(h.value).into_owned(),
                )
            })
            .collect();
        let length = headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, v)| v.parse().unwrap());
        if buf.len() < head + length {
            continue;
        }
        break Recorded {
            method: request.method.unwrap().to_owned(),
            path: request.path.unwrap().to_owned(),
            headers,
            body: String::from_utf8_lossy(&buf[head..head + length]).into_owned(),
        };
    };
    requests.borrow_mut().push(recorded.clone());
    match respond(&recorded) {
        Some(bytes) => {
            if let Err(error) = stream.write_all(&bytes).await {
                eprintln!("fake: answering {peer} failed: {error}");
            }
            let _ = stream.shutdown().await;
        }
        None => std::future::pending().await,
    }
}

/// A response with a `Content-Length` body.
pub(crate) fn reply(status: u16, headers: &[(&str, &str)], body: &str) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\n", body.len());
    for (name, value) in headers {
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out.into_bytes()
}

/// An address nothing listens on (see `rt::nothing_listens`).
pub(crate) async fn closed_uri() -> Uri {
    format!("http://{}", rt::nothing_listens()).parse().unwrap()
}

/// A fresh file in the temp directory with `contents`.
pub(crate) fn temp_file(name: &str, contents: impl AsRef<[u8]>) -> PathBuf {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("grpc-compio-google-{}-{n}", std::process::id()));
    rt::on_the_real_disk(|| {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), contents).unwrap();
    });
    dir.join(name)
}

/// An environment with only `vars`.
pub(crate) fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<OsString> + use<> {
    let vars: Vec<(String, String)> = vars
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |name| {
        vars.iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| OsString::from(v))
    }
}

/// The service account key the tests sign with (generated for these tests
/// only).
pub(crate) const TEST_KEY: &str = include_str!("../../tests/data/test-key.pem");

/// A service account file with [`TEST_KEY`].
pub(crate) fn service_account_json() -> String {
    serde_json::json!({
        "type": "service_account",
        "project_id": "test",
        "private_key_id": "key-1",
        "private_key": TEST_KEY,
        "client_email": "sa@test.iam.gserviceaccount.com",
        "client_id": "123",
    })
    .to_string()
}

/// An `authorized_user` file.
pub(crate) const AUTHORIZED_USER: &str = r#"{"type":"authorized_user","client_id":"cid","client_secret":"csecret","refresh_token":"rtoken"}"#;
