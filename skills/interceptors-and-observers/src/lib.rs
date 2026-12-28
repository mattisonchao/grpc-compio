//! The interceptor examples of the interceptors-and-observers skill:
//!
//! - [`CallMetrics`], a server [`Interceptor`] that counts calls by method and
//!   status code and times them, ending exactly once even when a call is
//!   cut short;
//! - [`BearerAuth`], a [`ClientInterceptor`] that adds an `authorization`
//!   header and opens the call again when the opening fails `UNAVAILABLE`.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use grpc_compio::client::ClientStream;
use grpc_compio::metadata::{Ascii, MetadataValue};
use grpc_compio::server::Call;
use grpc_compio::service::{CallHook, ClientInterceptor, ClientNext, Interceptor, Next};
use grpc_compio::{Code, Request, Status, rt};

/// What [`CallMetrics`] recorded for one method.
#[derive(Debug, Default, Clone)]
pub struct MethodStats {
    /// Calls that ended, by status code.
    pub by_code: HashMap<Code, u64>,
    /// The time from the start of each call to its end, added up.
    pub total: Duration,
    /// The longest call.
    pub slowest: Duration,
}

/// A server interceptor that counts and times every call, by method.
///
/// The interceptor starts the clock, and a hook stops it in
/// [`CallHook::on_end`], which runs once on every path: the handler's
/// status, a deadline, a client reset, a broken connection. Code after
/// `next.run(call).await` would miss the last three, because they cut the
/// interceptor's future short.
///
/// Add it per slot (it uses `Rc`, as everything per slot may):
///
/// ```
/// use skill_interceptors_and_observers::CallMetrics;
///
/// let metrics = CallMetrics::default();
/// let server = grpc_compio::server::Server::builder().interceptor(metrics.clone());
/// // ... later: metrics.snapshot()
/// ```
#[derive(Debug, Default, Clone)]
pub struct CallMetrics {
    stats: Rc<RefCell<HashMap<String, MethodStats>>>,
}

impl CallMetrics {
    /// What has been recorded so far, by method path.
    pub fn snapshot(&self) -> HashMap<String, MethodStats> {
        self.stats.borrow().clone()
    }
}

impl Interceptor for CallMetrics {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        call.hook(Timer {
            method: call.path().to_owned(),
            start: rt::now(),
            stats: self.stats.clone(),
        });
        next.run(call).await
    }
}

/// Stops one call's clock.
struct Timer {
    method: String,
    start: Instant,
    stats: Rc<RefCell<HashMap<String, MethodStats>>>,
}

impl CallHook for Timer {
    fn on_end(&self, status: &mut Status) {
        let elapsed = rt::now() - self.start;
        let mut stats = self.stats.borrow_mut();
        let method = stats.entry(self.method.clone()).or_default();
        *method.by_code.entry(status.code()).or_default() += 1;
        method.total += elapsed;
        method.slowest = method.slowest.max(elapsed);
    }
}

/// A client interceptor that sends a bearer token with every call, and opens a
/// call again, up to `retries` times, when the opening fails `UNAVAILABLE`
/// (no connection could be made, say).
///
/// Only the opening is retried: once a call is open its messages may have
/// gone out, and the channel's retry policy (from the service config)
/// retries those calls, replaying what was sent.
///
/// ```
/// use grpc_compio::client::Endpoint;
/// use skill_interceptors_and_observers::BearerAuth;
///
/// let channel = Endpoint::from_static("http://[::1]:50051")
///     .connect_lazy()
///     .interceptor(BearerAuth::new("secret").retries(2));
/// ```
#[derive(Debug, Clone)]
pub struct BearerAuth {
    header: MetadataValue<Ascii>,
    retries: u32,
    backoff: Duration,
}

impl BearerAuth {
    /// Sends `Bearer <token>`; no retries.
    ///
    /// # Panics
    ///
    /// If `token` isn't valid in a header.
    pub fn new(token: &str) -> Self {
        BearerAuth {
            header: format!("Bearer {token}").parse().expect("a valid token"),
            retries: 0,
            backoff: Duration::from_millis(20),
        }
    }

    /// Opens a call up to `retries` more times when the opening fails
    /// `UNAVAILABLE`, waiting a little longer each time.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }
}

impl ClientInterceptor for BearerAuth {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let (mut metadata, extensions, ()) = request.into_parts();
        metadata.insert("authorization", self.header.clone());
        let mut attempt = 0;
        loop {
            // Each attempt gets the same metadata and options.
            let request = Request::from_parts(metadata.clone(), extensions.clone(), ());
            match next.run(path, request).await {
                Err(status) if status.code() == Code::Unavailable && attempt < self.retries => {
                    attempt += 1;
                    rt::sleep(self.backoff * attempt).await;
                }
                opened => return opened,
            }
        }
    }
}
