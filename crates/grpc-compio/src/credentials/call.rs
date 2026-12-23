//! Call credentials: metadata a client adds to each call, such as a bearer
//! token.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use super::Protection;
use crate::metadata::{MetadataMap, MetadataValue};
use crate::{Code, Status, rt};

/// What call credentials know about the call they are asked for.
#[derive(Debug, Clone, Copy)]
pub struct CredentialsRequest<'a> {
    service_url: &'a str,
    method_name: &'a str,
    protection: Protection,
}

/// The old name of [`CredentialsRequest`], after grpc-go's
/// `credentials.RequestInfo`.
#[deprecated(since = "0.13.0", note = "renamed to `CredentialsRequest`")]
pub type RequestInfo<'a> = CredentialsRequest<'a>;

impl<'a> CredentialsRequest<'a> {
    /// The URL of the service the call goes to, as gRPC builds it for token
    /// audiences: `https://<authority>/<package.Service>`, without the port
    /// when it is 443. The authority is the call's own when it sets one
    /// ([`Request::set_authority`](crate::Request::set_authority)), else
    /// the channel's.
    pub fn service_url(&self) -> &'a str {
        self.service_url
    }

    /// The method's name, without its service: `Method` of
    /// `/package.Service/Method`.
    pub fn method_name(&self) -> &'a str {
        self.method_name
    }

    /// How well the channel's connections are protected.
    pub fn protection(&self) -> Protection {
        self.protection
    }

    /// The old name of [`protection`](Self::protection).
    #[deprecated(since = "0.13.0", note = "renamed to `protection`")]
    pub fn security_level(&self) -> Protection {
        self.protection
    }
}

/// Credentials a client attaches to each call, as metadata: a bearer token,
/// a signed request, or whatever a server expects. gRPC's "call
/// credentials", or a credentials plugin.
///
/// Set them with
/// [`Endpoint::call_credentials`](crate::client::Endpoint::call_credentials).
/// The channel asks for them before each call opens, on the channel's slot
/// (the future needs no `Send`), and bounded by the call's deadline.
///
/// ```
/// use grpc_compio::credentials::{CallCredentials, CredentialsRequest};
/// use grpc_compio::metadata::MetadataMap;
/// use grpc_compio::Status;
///
/// /// Signs every call with the method it calls.
/// struct Signed;
///
/// impl CallCredentials for Signed {
///     async fn metadata(&self, info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
///         let mut metadata = MetadataMap::new();
///         let signature = format!("sig-of-{}", info.method_name());
///         metadata.insert("x-signature", signature.parse().unwrap());
///         Ok(metadata)
///     }
/// }
/// ```
pub trait CallCredentials: 'static {
    /// The metadata to add to the call `info` describes.
    ///
    /// An error fails the call with it, except for the codes gRFC A54
    /// reserves for the server (`InvalidArgument`, `NotFound`,
    /// `AlreadyExists`, `FailedPrecondition`, `Aborted`, `OutOfRange`,
    /// `DataLoss`), which become `Internal`.
    fn metadata(
        &self,
        info: &CredentialsRequest<'_>,
    ) -> impl Future<Output = Result<MetadataMap, Status>>;

    /// Whether the credentials may only be sent over a connection with
    /// privacy and integrity (TLS, or local credentials over a Unix
    /// socket). Default `true`, as gRPC requires: over anything weaker, the
    /// call fails with `Unauthenticated` without asking for them.
    fn requires_transport_security(&self) -> bool {
        true
    }
}

/// A bearer token: `authorization: Bearer <token>` on every call.
///
/// Sent only over TLS (or local credentials on a Unix socket), unless
/// [`allow_insecure`](Self::allow_insecure) says otherwise.
///
/// ```
/// # #[cfg(feature = "tls")] {
/// use grpc_compio::client::Endpoint;
/// use grpc_compio::credentials::BearerToken;
///
/// let endpoint = Endpoint::from_static("https://example.com")
///     .call_credentials(BearerToken::new("secret").unwrap());
/// # }
/// ```
#[derive(Clone)]
pub struct BearerToken {
    header: MetadataValue<crate::metadata::Ascii>,
    allow_insecure: bool,
}

impl fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BearerToken")
            .field("allow_insecure", &self.allow_insecure)
            .finish_non_exhaustive()
    }
}

impl BearerToken {
    /// A bearer token.
    ///
    /// # Errors
    ///
    /// [`TokenError`] if the token is empty or isn't visible ASCII.
    pub fn new(token: impl AsRef<str>) -> Result<Self, TokenError> {
        let token = token.as_ref();
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(TokenError::NotVisibleAscii);
        }
        let mut header: MetadataValue<_> = format!("Bearer {token}")
            .parse()
            .map_err(|_| TokenError::NotVisibleAscii)?; // coverage: unreachable (visible ASCII, checked above, always parses as a header value)
        header.set_sensitive(true);
        Ok(BearerToken {
            header,
            allow_insecure: false,
        })
    }

    /// Also sends the token over plaintext connections. Default `false`:
    /// anyone on the path could read it. Only for tests, or networks that
    /// are private by other means.
    pub fn allow_insecure(mut self, allow: bool) -> Self {
        self.allow_insecure = allow;
        self
    }
}

impl CallCredentials for BearerToken {
    async fn metadata(&self, _info: &CredentialsRequest<'_>) -> Result<MetadataMap, Status> {
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", self.header.clone());
        Ok(metadata)
    }

    fn requires_transport_security(&self) -> bool {
        !self.allow_insecure
    }
}

/// Why [`BearerToken::new`] refused a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum TokenError {
    /// The token is empty or not visible ASCII.
    #[error("a bearer token must be non-empty visible ASCII")]
    NotVisibleAscii,
}

/// [`CallCredentials`], boxed so different kinds can share a list.
trait DynCallCredentials {
    fn metadata<'a>(
        &'a self,
        info: &'a CredentialsRequest<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<MetadataMap, Status>> + 'a>>;
    fn requires_transport_security(&self) -> bool;
}

impl<C: CallCredentials> DynCallCredentials for C {
    fn metadata<'a>(
        &'a self,
        info: &'a CredentialsRequest<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<MetadataMap, Status>> + 'a>> {
        Box::pin(CallCredentials::metadata(self, info))
    }

    fn requires_transport_security(&self) -> bool {
        CallCredentials::requires_transport_security(self)
    }
}

/// Call credentials for one call, on top of the channel's: what
/// [`Request::set_call_credentials`](crate::Request::set_call_credentials)
/// puts in the request's extensions, where the channel reads it after the
/// config selector's filters have run. Credentials added with
/// [`push`](Self::push) are asked in order and their metadata merged, as
/// gRPC C++'s `CompositeCallCredentials`.
///
/// The same rules as the channel's credentials apply: credentials that
/// require transport security fail the call `Unauthenticated` on an
/// insecure channel without being asked; they are asked once per call,
/// after the channel's, within the call's deadline, on the channel's slot.
///
/// A filter (such as xDS's GCP authentication filter) puts its own in
/// [`FilterRequest::extensions`](crate::client::__internal::FilterRequest), replacing
/// the application's or pushing onto them:
///
/// ```
/// use grpc_compio::credentials::{BearerToken, PerCallCredentials};
///
/// let mut extensions = http::Extensions::new();
/// let token = BearerToken::new("from-the-filter").unwrap();
/// match extensions.get_mut::<PerCallCredentials>() {
///     Some(credentials) => credentials.push(token),
///     None => {
///         extensions.insert(PerCallCredentials::new(token));
///     }
/// }
/// ```
#[derive(Clone)]
pub struct PerCallCredentials(Vec<Arc<dyn DynCallCredentials + Send + Sync>>);

impl fmt::Debug for PerCallCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PerCallCredentials({})", self.0.len())
    }
}

impl PerCallCredentials {
    /// `credentials` alone.
    pub fn new<C: CallCredentials + Send + Sync>(credentials: C) -> Self {
        PerCallCredentials(vec![Arc::new(credentials)])
    }

    /// Adds `credentials`, asked after the ones already here.
    pub fn push<C: CallCredentials + Send + Sync>(&mut self, credentials: C) {
        self.0.push(Arc::new(credentials));
    }
}

/// Makes the call credentials of one channel, on its slot.
type Maker = Arc<dyn Fn() -> Rc<dyn DynCallCredentials> + Send + Sync>;

/// The call credentials of an endpoint, in the order they were added: each
/// as a maker, so the endpoint stays `Send` while every channel gets its own
/// credentials, which need not be.
#[derive(Clone, Default)]
pub(crate) struct CallCredentialsList(Vec<Maker>);

impl fmt::Debug for CallCredentialsList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CallCredentialsList({})", self.0.len())
    }
}

impl CallCredentialsList {
    /// Adds credentials made by `make`, once per channel.
    pub(crate) fn push_with<C: CallCredentials>(
        &mut self,
        make: impl Fn() -> C + Send + Sync + 'static,
    ) {
        self.0.push(Arc::new(move || {
            Rc::new(make()) as Rc<dyn DynCallCredentials>
        }));
    }

    /// Adds `credentials`, cloned for each channel.
    pub(crate) fn push<C: CallCredentials + Clone + Send + Sync>(&mut self, credentials: C) {
        self.push_with(move || credentials.clone());
    }

    pub(crate) fn extend(&mut self, other: &CallCredentialsList) {
        self.0.extend(other.0.iter().cloned());
    }
}

/// `https://<authority>`, without the port when it is 443: the start of a
/// service URL.
fn origin(authority: &str) -> String {
    let host = authority.strip_suffix(":443").unwrap_or(authority);
    format!("https://{host}")
}

/// What a channel needs to apply its call credentials.
pub(crate) struct Binding {
    list: Vec<Rc<dyn DynCallCredentials>>,
    /// `https://<authority>`, the start of every service URL.
    origin: String,
    level: Protection,
    default_timeout: Option<Duration>,
}

impl fmt::Debug for Binding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Binding")
            .field("credentials", &self.list.len())
            .field("origin", &self.origin)
            .field("level", &self.level)
            .finish()
    }
}

impl Binding {
    /// The binding of `list` for a channel to `authority`, whose
    /// connections have security `level`. Made also without credentials,
    /// for the calls that bring their own.
    pub(crate) fn new(
        list: &CallCredentialsList,
        authority: &str,
        level: Protection,
        default_timeout: Option<Duration>,
    ) -> Rc<Binding> {
        Rc::new(Binding {
            list: list.0.iter().map(|make| make()).collect(),
            origin: origin(authority),
            level,
            default_timeout,
        })
    }

    /// The channel has no call credentials of its own.
    pub(crate) fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// Adds the channel's credentials' metadata for a call to `path`
    /// (`/package.Service/Method`) to `metadata`. A call with an authority
    /// of its own (`authority`) gets them for that authority, as gRPC
    /// builds the service URL from the call's `:authority`. A failure adds
    /// nothing.
    pub(crate) async fn apply(
        &self,
        path: &str,
        authority: Option<&str>,
        metadata: &mut MetadataMap,
    ) -> Result<(), Status> {
        if self.list.is_empty() {
            return Ok(());
        }
        let list: Vec<&dyn DynCallCredentials> = self.list.iter().map(|c| &**c).collect();
        self.apply_list(&list, path, authority, metadata).await
    }

    /// Adds the metadata of one call's own credentials, as
    /// [`apply`](Self::apply) does the channel's.
    pub(crate) async fn apply_per_call(
        &self,
        credentials: &PerCallCredentials,
        path: &str,
        authority: Option<&str>,
        metadata: &mut MetadataMap,
    ) -> Result<(), Status> {
        let list: Vec<&dyn DynCallCredentials> = credentials
            .0
            .iter()
            .map(|c| &**c as &dyn DynCallCredentials)
            .collect();
        self.apply_list(&list, path, authority, metadata).await
    }

    async fn apply_list(
        &self,
        list: &[&dyn DynCallCredentials],
        path: &str,
        authority: Option<&str>,
        metadata: &mut MetadataMap,
    ) -> Result<(), Status> {
        if self.level < Protection::Privacy && list.iter().any(|c| c.requires_transport_security())
        {
            return Err(Status::unauthenticated(
                "transport: cannot send secure credentials on an insecure connection",
            ));
        }
        let (service, method) = path
            .strip_prefix('/')
            .and_then(|p| p.rsplit_once('/'))
            .unwrap_or(("", path));
        let service_url = match authority {
            Some(authority) => format!("{}/{service}", origin(authority)),
            None => format!("{}/{service}", self.origin),
        };
        let info = CredentialsRequest {
            service_url: &service_url,
            method_name: method,
            protection: self.level,
        };
        let requested = metadata
            .get("grpc-timeout")
            .and_then(|v| crate::timeout::decode_timeout(v.as_encoded_bytes()));
        let timeout = [requested, self.default_timeout]
            .into_iter()
            .flatten()
            .min();
        // All or nothing: credentials that fail leave `metadata` as it was.
        let mut added = MetadataMap::new();
        for credentials in list {
            let fetch = credentials.metadata(&info);
            let fetched = match timeout {
                None => fetch.await,
                Some(timeout) => rt::timeout(timeout, fetch).await.unwrap_or_else(|_| {
                    Err(Status::deadline_exceeded(
                        "deadline exceeded while getting call credentials",
                    ))
                }),
            };
            added.merge(fetched.map_err(restrict)?);
        }
        metadata.merge(added);
        Ok(())
    }
}

/// A failure of call credentials, with the codes gRFC A54 keeps for servers
/// turned into `Internal`.
fn restrict(status: Status) -> Status {
    match status.code() {
        Code::InvalidArgument
        | Code::NotFound
        | Code::AlreadyExists
        | Code::FailedPrecondition
        | Code::Aborted
        | Code::OutOfRange
        | Code::DataLoss => Status::internal(format!(
            "call credentials returned an illegal status code {:?}: {}",
            status.code(),
            status.message()
        )),
        _ => status,
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "binding_tests.rs"]
mod binding_tests;
