//! The token cache that clones of a credential share, across cores.
//!
//! A token with less than [`REFRESH_BEFORE`] left is refreshed before use,
//! and the call waits for it (gRPC C++'s threshold). From
//! [`PREFETCH_BEFORE`] before expiry the cached token is still served while
//! one background refresh runs. Only one fetch runs at a time; the calls
//! waiting for it share its result. The fetch is a detached task on the core
//! that starts it, so cancelling a call never strands the others.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_channel::oneshot;
use grpc_compio::Status;
use grpc_compio::metadata::AsciiMetadataValue;
use grpc_compio::rt;

/// Refresh, and wait, when a token has less than this left.
pub(crate) const REFRESH_BEFORE: Duration = Duration::from_secs(60);
/// Refresh in the background when a token has less than this left.
pub(crate) const PREFETCH_BEFORE: Duration = Duration::from_secs(300);
/// How long one fetch may take.
pub(crate) const FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// A token: the header value to send, and when it stops being valid.
#[derive(Clone)]
pub(crate) struct Token {
    pub(crate) value: AsciiMetadataValue,
    pub(crate) expires_at: Instant,
}

impl Token {
    /// A token whose header value is `value`, valid for `lifetime`.
    pub(crate) fn new(value: &str, lifetime: Duration) -> Result<Self, String> {
        let mut value: AsciiMetadataValue = value
            .parse()
            .map_err(|_| "the token isn't a valid header value".to_owned())?;
        value.set_sensitive(true);
        Ok(Token {
            value,
            expires_at: rt::now() + lifetime,
        })
    }
}

/// What a fetch returns.
pub(crate) type FetchResult = Result<Token, String>;
type FetchFuture = Pin<Box<dyn Future<Output = FetchResult>>>;
type Fetch = dyn Fn() -> FetchFuture + Send + Sync;

/// A shared cache of one token.
#[derive(Clone)]
pub(crate) struct TokenCache {
    state: Arc<Mutex<State>>,
    fetch: Arc<Fetch>,
    timeout: Duration,
}

impl fmt::Debug for TokenCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenCache").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct State {
    token: Option<Token>,
    /// `Some` while a fetch runs: the calls waiting for it.
    waiters: Option<Vec<oneshot::Sender<FetchResult>>>,
}

impl TokenCache {
    /// A cache that gets tokens from `fetch`.
    pub(crate) fn new<F, Fut>(fetch: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = FetchResult> + 'static,
    {
        TokenCache {
            state: Arc::default(),
            fetch: Arc::new(move || Box::pin(fetch()) as FetchFuture),
            timeout: FETCH_TIMEOUT,
        }
    }

    /// The same cache with fetches bounded by `timeout`.
    #[cfg(test)]
    pub(crate) fn fetch_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A valid token: the cached one, or a fresh one.
    pub(crate) async fn get(&self) -> Result<AsciiMetadataValue, Status> {
        let now = rt::now();
        let receiver = {
            let mut state = self.lock();
            if let Some(token) = &state.token
                && token.expires_at > now + REFRESH_BEFORE
            {
                let value = token.value.clone();
                if token.expires_at <= now + PREFETCH_BEFORE && state.waiters.is_none() {
                    state.waiters = Some(Vec::new());
                    drop(state);
                    self.start_fetch();
                }
                return Ok(value);
            }
            let (sender, receiver) = oneshot::channel();
            let start = match &mut state.waiters {
                Some(waiters) => {
                    waiters.push(sender);
                    false
                }
                None => {
                    state.waiters = Some(vec![sender]);
                    true
                }
            };
            drop(state);
            if start {
                self.start_fetch();
            }
            receiver
        };
        match receiver.await {
            Ok(Ok(token)) => Ok(token.value),
            Ok(Err(e)) => Err(Status::unavailable(e)),
            Err(oneshot::Canceled) => Err(Status::unavailable("the token fetch was cancelled")),
        }
    }

    /// Runs one fetch, then hands its result to the waiters.
    fn start_fetch(&self) {
        let cache = self.clone();
        let mut flight = Flight(Some(self.clone()));
        rt::spawn(async move {
            let timeout = cache.timeout;
            let result = match rt::timeout(timeout, (cache.fetch)()).await {
                Ok(result) => result,
                Err(_) => Err(format!("fetching a token timed out after {timeout:?}")),
            };
            if let Err(e) = &result {
                tracing::warn!("fetching a Google token failed: {e}");
            }
            flight.disarm();
            cache.finish(Some(result));
        })
        .detach();
    }

    /// Ends the running fetch with `result`; `None` drops the waiters,
    /// whose calls fail.
    fn finish(&self, result: Option<FetchResult>) {
        let waiters = {
            let mut state = self.lock();
            if let Some(Ok(token)) = &result {
                state.token = Some(token.clone());
            }
            state.waiters.take().unwrap_or_default()
        };
        if let Some(result) = result {
            for waiter in waiters {
                let _ = waiter.send(result.clone());
            }
        }
    }
}

/// A running fetch. If its task ends without a result (it panicked, or its
/// runtime shut down), dropping this ends the fetch so the waiting calls
/// fail and the next call starts a new one.
struct Flight(Option<TokenCache>);

impl Drop for Flight {
    fn drop(&mut self) {
        if let Some(cache) = self.0.take() {
            cache.finish(None);
        }
    }
}

impl Flight {
    /// The fetch ended with a result: dropping does nothing.
    fn disarm(&mut self) {
        self.0 = None;
    }
}
