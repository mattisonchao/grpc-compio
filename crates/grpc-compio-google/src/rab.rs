//! Regional access boundaries: the `x-allowed-locations` header, as gRPC
//! C++'s `RegionalAccessBoundaryFetcher` and `EmailFetcher` send it.
//!
//! Off unless `GRPC_EXPERIMENTAL_REGIONAL_ACCESS_BOUNDARY_LOOKUP` is true,
//! as in C++. Credentials look up their identity's allowed locations at the
//! IAM credentials service with their own token, and send them on later
//! calls; a call never waits for the lookup. A result is kept 6 hours and
//! looked up again from an hour before it expires; a failed lookup is
//! retried after a backoff of 1 s, doubling to 60 s, with 20% jitter. Calls
//! to regional endpoints (`rep.googleapis.com`) don't send the header.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use grpc_compio::metadata::{AsciiMetadataValue, MetadataMap};
use grpc_compio::rt;
use http::Uri;
use serde_json::Value;

use crate::http::{HttpClient, Request};
use crate::token::{Env, MetadataServer, metadata_get};

/// Turns the lookups on, as in gRPC C++.
pub(crate) const ENV: &str = "GRPC_EXPERIMENTAL_REGIONAL_ACCESS_BOUNDARY_LOOKUP";
const HEADER: &str = "x-allowed-locations";
const CACHE_DURATION: Duration = Duration::from_secs(6 * 3600);
const SOFT_GRACE: Duration = Duration::from_secs(3600);
const REGIONAL_ENDPOINT: &str = "rep.googleapis.com";
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(60);
const EMAIL_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/email";
/// The IAM credentials service.
pub(crate) const IAM_CREDENTIALS: &str = "https://iamcredentials.googleapis.com";

/// Whether `ENV` turns the lookups on: C++'s `IsExperimentEnvVarEnabled`
/// with a default of false. True, yes or 1, and false, no or 0, in any
/// case; anything else is off.
pub(crate) fn enabled(env: Env<'_>) -> bool {
    env(ENV).is_some_and(|value| {
        matches!(
            value.to_str().map(str::to_ascii_lowercase).as_deref(),
            Some("true" | "yes" | "1")
        )
    })
}

/// The allowed locations of the service account `email`.
pub(crate) fn service_account_url(base: &str, email: &str) -> String {
    format!("{base}/v1/projects/-/serviceAccounts/{email}/allowedLocations")
}

/// C++'s backoff: 1 s, times 2 up to 60 s, with 20% jitter.
#[derive(Debug)]
struct Backoff(Duration);

impl Default for Backoff {
    fn default() -> Self {
        Backoff(Duration::from_secs(1))
    }
}

impl Backoff {
    fn next_delay(&mut self) -> Duration {
        let current = self.0;
        self.0 = (current * 2).min(Duration::from_secs(60));
        // A factor in [0.8, 1.2].
        let jitter = 0.8 + 0.4 * (rt::random_u64() % 1_000_001) as f64 / 1_000_000.0;
        current.mul_f64(jitter)
    }
}

/// The host of the authority in `service_url` (`https://<authority>/...`).
pub(crate) fn host_of(service_url: &str) -> &str {
    let rest = service_url
        .split_once("://")
        .map_or(service_url, |(_, r)| r);
    let authority = rest.split('/').next().unwrap_or(rest);
    if let Some(bracketed) = authority.strip_prefix('[') {
        // [v6]:port
        return bracketed.split(']').next().unwrap_or(bracketed);
    }
    match authority.rsplit_once(':') {
        Some((host, port))
            if !host.is_empty()
                && !host.contains(':')
                && port.bytes().all(|b| b.is_ascii_digit()) =>
        {
            host
        }
        _ => authority,
    }
}

/// Whether calls to `service_url` go to a regional endpoint.
fn is_regional(service_url: &str) -> bool {
    let host = host_of(service_url);
    host == REGIONAL_ENDPOINT || host.ends_with(&format!(".{REGIONAL_ENDPOINT}"))
}

/// One identity's regional access boundary. Clones share it.
#[derive(Clone)]
pub(crate) struct Rab(Arc<Inner>);

impl std::fmt::Debug for Rab {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rab")
            .field("uri", &self.0.uri)
            .finish_non_exhaustive()
    }
}

struct Inner {
    uri: Uri,
    client: HttpClient,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    cache: Option<(AsciiMetadataValue, Instant)>,
    pending: bool,
    next_fetch: Option<Instant>,
    backoff: Backoff,
}

impl Rab {
    /// The boundary at `url`, if `env` turns lookups on and `url` is valid,
    /// as C++'s `RegionalAccessBoundaryFetcher::Create`.
    pub(crate) fn create(url: &str, env: Env<'_>, client: HttpClient) -> Option<Self> {
        if !enabled(env) {
            return None;
        }
        match url.parse() {
            Ok(uri) => Some(Self::new(uri, client)),
            Err(e) => {
                tracing::info!(
                    "invalid regional access boundary URL {url:?} ({e}); not looking it up"
                );
                None
            }
        }
    }

    pub(crate) fn new(uri: Uri, client: HttpClient) -> Self {
        Rab(Arc::new(Inner {
            uri,
            client: client.timeout(LOOKUP_TIMEOUT),
            state: Mutex::default(),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// For a call to `service_url` authorized by `token`: starts a lookup if
    /// one is due, and adds the cached boundary to `metadata`.
    pub(crate) fn apply(
        &self,
        token: &AsciiMetadataValue,
        service_url: &str,
        metadata: &mut MetadataMap,
    ) {
        if is_regional(service_url) {
            return;
        }
        let now = rt::now();
        let mut state = self.lock();
        let stale = state
            .cache
            .as_ref()
            .is_none_or(|(_, expires)| *expires <= now + SOFT_GRACE);
        if stale && !state.pending && state.next_fetch.is_none_or(|next| next <= now) {
            state.pending = true;
            let rab = self.clone();
            let token = token.clone();
            rt::spawn(async move { rab.look_up(token).await }).detach();
        }
        if let Some((value, expires)) = &state.cache
            && *expires > now
        {
            metadata.insert(HEADER, value.clone());
        }
    }

    async fn look_up(&self, token: AsciiMetadataValue) {
        let authorization = token.to_str().unwrap_or_default().to_owned();
        let request = Request::get(self.0.uri.clone()).header("Authorization", authorization);
        let result = match self.0.client.send(request).await {
            Ok(response) if response.status == 200 => {
                encoded_locations(&response.body).ok_or_else(|| {
                    format!(
                        "no encodedLocations in {}",
                        String::from_utf8_lossy(&response.body)
                    )
                })
            }
            Ok(response) => Err(format!(
                "HTTP {}: {}",
                response.status,
                String::from_utf8_lossy(&response.body)
            )),
            Err(e) => Err(e.to_string()),
        };
        let mut state = self.lock();
        state.pending = false;
        match result {
            Ok(value) => {
                state.cache = Some((value, rt::now() + CACHE_DURATION));
                state.backoff = Backoff::default();
            }
            Err(e) => {
                tracing::info!(
                    "regional access boundary lookup will be retried after failing: {e}"
                );
                let delay = state.backoff.next_delay();
                state.next_fetch = Some(rt::now() + delay);
            }
        }
    }

    /// Where the boundary is looked up.
    #[cfg(test)]
    pub(crate) fn uri(&self) -> String {
        self.0.uri.to_string()
    }

    /// Sets the cached boundary, for tests of its expiry.
    #[cfg(test)]
    pub(crate) fn set_cache(&self, value: &str, expires_at: Instant) {
        self.lock().cache = Some((value.parse().unwrap(), expires_at));
    }

    /// Whether a lookup runs now, and when the next one may start.
    #[cfg(test)]
    pub(crate) fn pending(&self) -> (bool, Option<Instant>) {
        let state = self.lock();
        (state.pending, state.next_fetch)
    }
}

/// The non-empty `encodedLocations` of a lookup response, as a header value.
fn encoded_locations(body: &[u8]) -> Option<AsciiMetadataValue> {
    let json: Value = serde_json::from_slice(body).ok()?;
    let encoded = json.get("encodedLocations")?.as_str()?;
    if encoded.is_empty() {
        return None;
    }
    encoded.parse().ok()
}

/// Whether `email` looks like an email address, as C++'s
/// `EmailFetcher::IsValidEmail`: one `@`, not first or last, and a dot in
/// the domain that is neither its first nor last character.
pub(crate) fn is_valid_email(email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    if local.is_empty() || domain.is_empty() || domain.contains('@') {
        return false;
    }
    domain
        .char_indices()
        .any(|(i, c)| c == '.' && i > 0 && i < domain.len() - 1)
}

/// Compute Engine's boundary: the default service account's email comes
/// from the metadata server first, as C++'s `EmailFetcher`.
#[derive(Clone)]
pub(crate) struct EmailRab(Arc<EmailInner>);

impl std::fmt::Debug for EmailRab {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmailRab").finish_non_exhaustive()
    }
}

struct EmailInner {
    server: MetadataServer,
    client: HttpClient,
    iam: String,
    state: Mutex<EmailState>,
}

enum EmailState {
    /// No email yet; the next lookup may start at the instant.
    Idle {
        next: Option<Instant>,
        backoff: Backoff,
    },
    Fetching {
        backoff: Backoff,
    },
    Ready(Rab),
    /// The email isn't a service account's: no boundary.
    Disabled,
}

impl EmailRab {
    /// A boundary for the metadata server's default service account, if
    /// `env` turns lookups on.
    pub(crate) fn create(server: MetadataServer, client: HttpClient, env: Env<'_>) -> Option<Self> {
        enabled(env).then(|| Self::new(server, client, IAM_CREDENTIALS.to_owned()))
    }

    pub(crate) fn new(server: MetadataServer, client: HttpClient, iam: String) -> Self {
        EmailRab(Arc::new(EmailInner {
            server,
            client,
            iam,
            state: Mutex::new(EmailState::Idle {
                next: None,
                backoff: Backoff::default(),
            }),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, EmailState> {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts looking up the email, if it isn't known or being looked up
    /// and no backoff is running: C++ does this with each token fetch.
    pub(crate) fn start(&self) {
        let mut state = self.lock();
        let EmailState::Idle { next, backoff } = &mut *state else {
            return;
        };
        if next.is_some_and(|next| rt::now() < next) {
            return;
        }
        let backoff = std::mem::take(backoff);
        *state = EmailState::Fetching { backoff };
        let this = self.clone();
        rt::spawn(async move { this.fetch_email().await }).detach();
    }

    async fn fetch_email(&self) {
        let result = metadata_get(&self.0.client, &self.0.server, EMAIL_PATH).await;
        let mut state = self.lock();
        let EmailState::Fetching { backoff } = &mut *state else {
            return; // coverage: unreachable (only fetch_email leaves Fetching, and start spawns a fetch only from Idle)
        };
        let mut backoff = std::mem::take(backoff);
        *state = match result.and_then(|r| {
            String::from_utf8(r.body).map_err(|_| "the email is not UTF-8".to_owned())
        }) {
            Ok(email) => {
                let email = email.trim();
                if !is_valid_email(email) {
                    tracing::info!(
                        "not looking up a regional access boundary: {email:?} is not an email address"
                    );
                    EmailState::Disabled
                } else {
                    let url = service_account_url(&self.0.iam, email);
                    match url.parse() {
                        Ok(uri) => EmailState::Ready(Rab::new(uri, self.0.client.clone())),
                        Err(_) => EmailState::Disabled,
                    }
                }
            }
            Err(e) => {
                tracing::info!(
                    "regional access boundary: fetching the service account email failed: {e}"
                );
                EmailState::Idle {
                    next: Some(rt::now() + backoff.next_delay()),
                    backoff,
                }
            }
        };
    }

    /// As [`Rab::apply`], once the email is known.
    pub(crate) fn apply(
        &self,
        token: &AsciiMetadataValue,
        service_url: &str,
        metadata: &mut MetadataMap,
    ) {
        let rab = match &*self.lock() {
            EmailState::Ready(rab) => rab.clone(),
            _ => return,
        };
        rab.apply(token, service_url, metadata);
    }

    /// Which state the lookup is in, for tests.
    #[cfg(test)]
    pub(crate) fn state(&self) -> &'static str {
        match &*self.lock() {
            EmailState::Idle { next: None, .. } => "idle",
            EmailState::Idle { .. } => "backoff",
            EmailState::Fetching { .. } => "fetching",
            EmailState::Ready(_) => "ready",
            EmailState::Disabled => "disabled",
        }
    }
}
