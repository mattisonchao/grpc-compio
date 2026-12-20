//! Call credentials that read a JWT from a file ([gRFC A97]).
//!
//! [gRFC A97]: https://github.com/grpc/proposal/blob/master/A97-xds-jwt-call-creds.md

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;

use super::{CallCredentials, RequestInfo};
use crate::client::owner::backoff::{Backoff, BackoffConfig};
use crate::metadata::{AsciiMetadataValue, MetadataMap};
use crate::{Status, rt};

/// A token counts as expired this long before the `exp` it carries, for
/// clock skew and the time the server takes (gRFC A97).
const EXPIRY_MARGIN: Duration = Duration::from_secs(30);
/// A token this close to expiring is read again (gRFC A97, gRPC C++).
const REFRESH_BEFORE: Duration = Duration::from_secs(60);

/// A JWT read from a file, sent as `authorization: Bearer <token>` (gRFC
/// A97; gRPC's `JwtTokenFileCallCredentials`). xDS bootstraps configure it
/// as `jwt_token_file` call credentials.
///
/// The file is read when a call first needs the token, and then cached until
/// 30 seconds before the `exp` claim in the token, which is read but not
/// verified (that is the server's job). Within a minute of that, the next
/// call reads the file again, keeping the cached token if that fails. A
/// file that can't be read fails calls with `UNAVAILABLE`, and a token
/// without a readable `exp` with `UNAUTHENTICATED`; after a failure, calls
/// without a cached token fail with the same error, without reading the
/// file, until a backoff delay passes (gRPC's connection backoff: about 1 s,
/// growing to 2 minutes).
///
/// The file's contents are the token as they are, except that one trailing
/// newline (`\n` or `\r\n`) is dropped. gRPC C++ sends them as they are, so
/// a file written with `echo` gives it an invalid header.
///
/// Clones share the cache, across cores. The file is read synchronously, on
/// the core of the call that needs it, unlike gRPC C++'s background read:
/// it is small, read only when the cached token is missing or within a
/// minute of expiring, and at most once per refresh. Keep it on a local
/// disk.
///
/// ```
/// use grpc_compio::client::Endpoint;
/// use grpc_compio::credentials::JwtTokenFileCallCredentials;
///
/// let endpoint = Endpoint::from_static("https://example.com")
///     .call_credentials(JwtTokenFileCallCredentials::new("/var/run/secrets/token"));
/// ```
#[derive(Clone)]
pub struct JwtTokenFileCallCredentials {
    path: Arc<Path>,
    state: Arc<Mutex<State>>,
}

struct State {
    /// The cached header value and when it stops being used.
    token: Option<(AsciiMetadataValue, Instant)>,
    backoff: Backoff,
    /// After a failed read: the error, and when the file may be read again.
    failed: Option<(Status, Instant)>,
}

impl fmt::Debug for JwtTokenFileCallCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JwtTokenFileCallCredentials")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl JwtTokenFileCallCredentials {
    /// Credentials reading the token from `path`. The file isn't read yet.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        JwtTokenFileCallCredentials {
            path: Arc::from(path.into()),
            state: Arc::new(Mutex::new(State {
                token: None,
                backoff: Backoff::new(BackoffConfig::default(), seed),
                failed: None,
            })),
        }
    }

    /// The file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The header value to send at `now`, reading the file if needed.
    fn token(&self, now: Instant) -> Result<AsciiMetadataValue, Status> {
        let mut state = self.lock();
        let cached = state
            .token
            .as_ref()
            .filter(|(_, until)| *until > now)
            .map(|(value, until)| (value.clone(), *until));
        let backing_off = state
            .failed
            .as_ref()
            .filter(|(_, until)| *until > now)
            .map(|(status, _)| status.clone());
        match (&cached, backing_off) {
            // Fresh enough, or not to be read again yet.
            (Some((value, until)), backing_off)
                if *until > now + REFRESH_BEFORE || backing_off.is_some() =>
            {
                return Ok(value.clone());
            }
            (None, Some(status)) => return Err(status),
            _ => {}
        }
        let read = read_token(&self.path, SystemTime::now());
        match read {
            Ok((value, lifetime)) => {
                state.failed = None;
                state.backoff.reset();
                let until = (now + lifetime).checked_sub(EXPIRY_MARGIN).unwrap_or(now);
                state.token = Some((value.clone(), until));
                Ok(value)
            }
            Err(status) => {
                let delay = state.backoff.next_delay();
                state.failed = Some((status.clone(), now + delay));
                tracing::warn!(path = %self.path.display(), %status, "reading a JWT token file failed");
                // A cached token still in use stays in use.
                match cached {
                    Some((value, _)) => Ok(value),
                    None => Err(status),
                }
            }
        }
    }
}

impl CallCredentials for JwtTokenFileCallCredentials {
    async fn metadata(&self, _info: &RequestInfo<'_>) -> Result<MetadataMap, Status> {
        let value = self.token(rt::now())?;
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", value);
        Ok(metadata)
    }
}

/// The `authorization` value of the token in `path`, and how long until its
/// `exp` (zero if past) as of `wall_now`.
fn read_token(path: &Path, wall_now: SystemTime) -> Result<(AsciiMetadataValue, Duration), Status> {
    let contents = rt::on_the_real_disk(|| std::fs::read_to_string(path))
        .map_err(|e| Status::unavailable(format!("reading {}: {e}", path.display())))?;
    // One trailing newline, as `echo` writes; otherwise as it is (C++ trims
    // nothing).
    let token = contents
        .strip_suffix('\n')
        .map_or(contents.as_str(), |t| t.strip_suffix('\r').unwrap_or(t));
    let exp = jwt_expiry(token)?;
    let lifetime = exp.duration_since(wall_now).unwrap_or_default();
    let mut value: AsciiMetadataValue = format!("Bearer {token}")
        .parse()
        .map_err(|_| Status::unauthenticated("error parsing JWT token"))?;
    value.set_sensitive(true);
    Ok((value, lifetime))
}

/// The `exp` claim of `jwt`, unverified (as gRPC C++'s
/// `GetJwtExpirationTime`).
fn jwt_expiry(jwt: &str) -> Result<SystemTime, Status> {
    let invalid = || Status::unauthenticated("error parsing JWT token");
    let mut parts = jwt.split('.');
    let (Some(_), Some(payload), Some(_), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid());
    };
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .map_err(|_| invalid())?;
    let claims: serde_json::Value = serde_json::from_slice(&payload).map_err(|_| invalid())?;
    let exp = claims
        .get("exp")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(invalid)?;
    UNIX_EPOCH
        .checked_add(Duration::from_secs(exp))
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests;
