//! Per-call configuration (gRFC A31): what a call's method config is, which
//! filters see it, and what its load-balancing pick is told.
//!
//! A channel asks a [`ConfigSelector`] for each call's [`CallConfig`] when
//! the call starts. The resolver may supply one (xDS does, from its route
//! configuration); otherwise the channel uses its [`ServiceConfig`], which
//! is a `ConfigSelector` too.
//!
//! [`ServiceConfig`]: super::service_config::ServiceConfig

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::service_config::{HedgingPolicy, RetryPolicy, ServiceConfig};
use crate::Status;
use crate::metadata::MetadataMap;

/// Chooses each call's [`CallConfig`] from its method and metadata.
///
/// It runs on the call's core, once per call and before the call picks a
/// connection, so it should be quick: look the method up, read a header,
/// hash something. An `Err` fails the call with that status before it is
/// sent (xDS uses this for a route that names no cluster).
///
/// ```
/// use std::time::Duration;
///
/// use grpc_compio::Status;
/// use grpc_compio::client::{CallConfig, ConfigSelector};
/// use grpc_compio::metadata::MetadataMap;
///
/// /// Hashes `x-user` for ring_hash, and gives `/slow.Svc/*` a longer
/// /// timeout.
/// struct ByUser;
///
/// impl ConfigSelector for ByUser {
///     fn select(&self, method_path: &str, md: &MetadataMap) -> Result<CallConfig, Status> {
///         let mut config = CallConfig::default();
///         if let Some(user) = md.get("x-user") {
///             config.request_hash = Some(fnv1a(user.as_bytes()));
///         }
///         if method_path.starts_with("/slow.Svc/") {
///             config.timeout = Some(Duration::from_secs(60));
///         }
///         Ok(config)
///     }
/// }
///
/// fn fnv1a(bytes: &[u8]) -> u64 {
///     bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
///         (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
///     })
/// }
/// # let _ = ByUser.select("/slow.Svc/Get", &MetadataMap::new()).unwrap();
/// ```
pub trait ConfigSelector: 'static {
    /// The configuration of a call to `method_path` (`/package.Service/Method`)
    /// with request metadata `md`.
    fn select(&self, method_path: &str, md: &MetadataMap) -> Result<CallConfig, Status>;
}

/// How one call is made: what [`ConfigSelector::select`] returns.
///
/// Every field is optional; [`CallConfig::default`] is a call with no
/// method config, no filters and nothing for the picker. Fields are public
/// and the struct is `#[non_exhaustive]`: start from the default and set
/// what applies.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct CallConfig {
    /// Values handed to the load-balancing picker with this call.
    pub pick_attributes: PickAttributes,
    /// A hash of the request, for hash-based policies such as ring_hash.
    pub request_hash: Option<u64>,
    /// The call's timeout. The call's own deadline still applies: whichever
    /// ends first wins (see [`CallConfig::deadline`]).
    pub timeout: Option<Duration>,
    /// How failed attempts are retried. At most one of this and
    /// [`hedging_policy`](Self::hedging_policy) is set.
    pub retry_policy: Option<RetryPolicy>,
    /// How the call is hedged.
    pub hedging_policy: Option<HedgingPolicy>,
    /// Whether the call waits for a connection instead of failing fast.
    /// `None` leaves it to the call.
    pub wait_for_ready: Option<bool>,
    /// The largest request message the call may send.
    pub max_request_message_bytes: Option<usize>,
    /// The largest response message the call accepts.
    pub max_response_message_bytes: Option<usize>,
    /// Filters that see the call, in order: each one's request hooks run
    /// in this order and its response hooks in reverse.
    pub filters: Vec<Rc<dyn ClientCallFilter>>,
}

impl CallConfig {
    /// The deadline of a call started at `now` whose own deadline is
    /// `call_deadline`: the earlier of that and `now + timeout`.
    pub fn deadline(&self, now: Instant, call_deadline: Option<Instant>) -> Option<Instant> {
        let from_config = self.timeout.and_then(|t| now.checked_add(t));
        match (from_config, call_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
}

impl fmt::Debug for CallConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallConfig")
            .field("pick_attributes", &self.pick_attributes)
            .field("request_hash", &self.request_hash)
            .field("timeout", &self.timeout)
            .field("retry_policy", &self.retry_policy)
            .field("hedging_policy", &self.hedging_policy)
            .field("wait_for_ready", &self.wait_for_ready)
            .field("max_request_message_bytes", &self.max_request_message_bytes)
            .field(
                "max_response_message_bytes",
                &self.max_response_message_bytes,
            )
            .field("filters", &self.filters.len())
            .finish()
    }
}

/// The service config is the selector a channel uses when its resolver
/// gives none: each call gets its method's config, and no filters.
impl ConfigSelector for ServiceConfig {
    fn select(&self, method_path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
        let Some(method) = self.method_config(method_path) else {
            return Ok(CallConfig::default());
        };
        Ok(CallConfig {
            timeout: method.timeout(),
            retry_policy: method.retry_policy().cloned(),
            hedging_policy: method.hedging_policy().cloned(),
            wait_for_ready: method.wait_for_ready(),
            max_request_message_bytes: method.max_request_message_bytes(),
            max_response_message_bytes: method.max_response_message_bytes(),
            ..CallConfig::default()
        })
    }
}

/// Typed values a [`ConfigSelector`] or a filter hands to the
/// load-balancing picker with one call, one per type.
///
/// It is the client's per-core counterpart of `http::Extensions`: values
/// need not be `Send`, and clones share them.
///
/// ```
/// use grpc_compio::client::PickAttributes;
///
/// #[derive(Debug, PartialEq)]
/// struct OverrideHost(String);
///
/// let mut attrs = PickAttributes::new();
/// attrs.insert(OverrideHost("10.0.0.7:443".into()));
/// assert_eq!(attrs.get::<OverrideHost>(), Some(&OverrideHost("10.0.0.7:443".into())));
/// ```
#[derive(Clone, Default)]
pub struct PickAttributes {
    values: HashMap<TypeId, Rc<dyn Any>>,
}

impl PickAttributes {
    /// No attributes.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the value of type `T`, replacing any before.
    pub fn insert<T: 'static>(&mut self, value: T) {
        self.values.insert(TypeId::of::<T>(), Rc::new(value));
    }

    /// The value of type `T`, if set.
    pub fn get<T: 'static>(&self) -> Option<&T> {
        self.values.get(&TypeId::of::<T>())?.downcast_ref()
    }

    /// Removes the value of type `T`, reporting whether there was one.
    pub fn remove<T: 'static>(&mut self) -> bool {
        self.values.remove(&TypeId::of::<T>()).is_some()
    }

    /// Whether no value is set.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

impl fmt::Debug for PickAttributes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PickAttributes")
            .field("len", &self.values.len())
            .finish()
    }
}

/// A filter on a channel's calls, from a [`CallConfig`]: xDS uses them for
/// fault injection and stateful session affinity.
///
/// The filter itself is shared by every call it applies to; for each call
/// it makes a [`CallFilter`] that holds that call's state and sees the
/// call's steps.
///
/// ```
/// use grpc_compio::Status;
/// use grpc_compio::client::{CallFilter, ClientCallFilter, FilterRequest, FilterStart};
/// use grpc_compio::metadata::MetadataMap;
///
/// /// Remembers the `x-session` the server sets and sends it back.
/// #[derive(Default)]
/// struct Session(std::rc::Rc<std::cell::RefCell<Option<String>>>);
///
/// struct SessionCall(std::rc::Rc<std::cell::RefCell<Option<String>>>);
///
/// impl ClientCallFilter for Session {
///     fn new_call(&self, _method_path: &str) -> Box<dyn CallFilter> {
///         Box::new(SessionCall(self.0.clone()))
///     }
/// }
///
/// impl CallFilter for SessionCall {
///     fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
///         if let Some(id) = self.0.borrow().as_deref() {
///             request.metadata.insert("x-session", id.parse().unwrap());
///         }
///         FilterStart::proceed()
///     }
///
///     fn on_response_headers(&mut self, headers: &mut MetadataMap) -> Result<(), Status> {
///         if let Some(id) = headers.get("x-session").and_then(|v| v.to_str().ok()) {
///             *self.0.borrow_mut() = Some(id.to_owned());
///         }
///         Ok(())
///     }
/// }
/// # let _ = Session::default().new_call("/a.B/C");
/// ```
pub trait ClientCallFilter: 'static {
    /// The filter's part in one call to `method_path`.
    fn new_call(&self, method_path: &str) -> Box<dyn CallFilter>;
}

/// One call, as a [`ClientCallFilter`] follows it.
///
/// The hooks run in order: [`start`](Self::start) once, before the call
/// picks a connection; [`on_request_headers`](Self::on_request_headers)
/// for each attempt sent; [`on_response_headers`](Self::on_response_headers)
/// when the committed attempt's headers arrive; [`on_end`](Self::on_end)
/// once, with the call's final status. All but `start` have default
/// implementations that do nothing.
pub trait CallFilter {
    /// The call is starting. The filter may change its metadata and pick
    /// attributes, delay it, or fail it.
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart;

    /// An attempt's request headers are about to be sent. An `Err` fails
    /// the call with that status.
    fn on_request_headers(&mut self, headers: &mut MetadataMap) -> Result<(), Status> {
        let _ = headers;
        Ok(())
    }

    /// The response headers arrived. An `Err` fails the call with that
    /// status.
    fn on_response_headers(&mut self, headers: &mut MetadataMap) -> Result<(), Status> {
        let _ = headers;
        Ok(())
    }

    /// The call ended with `status`, whose metadata is the trailers.
    fn on_end(&mut self, status: &Status) {
        let _ = status;
    }
}

/// What [`CallFilter::start`] may look at and change.
#[derive(Debug)]
#[non_exhaustive]
pub struct FilterRequest<'a> {
    /// The method called: `/package.Service/Method`.
    pub method_path: &'a str,
    /// The call's request metadata.
    pub metadata: &'a mut MetadataMap,
    /// What the picker will be told.
    pub pick_attributes: &'a mut PickAttributes,
}

impl<'a> FilterRequest<'a> {
    /// The request of a call to `method_path`.
    pub fn new(
        method_path: &'a str,
        metadata: &'a mut MetadataMap,
        pick_attributes: &'a mut PickAttributes,
    ) -> Self {
        FilterRequest {
            method_path,
            metadata,
            pick_attributes,
        }
    }
}

/// How [`CallFilter::start`] lets a call go on: after an optional delay,
/// either on to the next filter and the transport, or failed.
#[derive(Debug, Clone)]
pub struct FilterStart {
    delay: Duration,
    outcome: Result<(), Status>,
}

impl FilterStart {
    /// Go on now.
    pub fn proceed() -> Self {
        FilterStart {
            delay: Duration::ZERO,
            outcome: Ok(()),
        }
    }

    /// Fail the call with `status`.
    pub fn fail(status: Status) -> Self {
        FilterStart {
            delay: Duration::ZERO,
            outcome: Err(status),
        }
    }

    /// The same, but only once `delay` has passed (counted against the
    /// call's deadline).
    #[must_use]
    pub fn after(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// How long the call waits first.
    pub fn delay(&self) -> Duration {
        self.delay
    }

    /// Whether the call then goes on, or the status it fails with.
    pub fn outcome(&self) -> Result<(), &Status> {
        self.outcome.as_ref().map(|_| ())
    }

    /// Takes the outcome.
    pub fn into_outcome(self) -> Result<(), Status> {
        self.outcome
    }
}

/// Runs the `start` of each of `filters` in order: the delays add up, and
/// the first failure stops the rest. Returns the per-call filters with the
/// combined decision.
#[allow(dead_code)] // Called by calls once the selector is wired into them.
pub(crate) fn start_filters(
    filters: &[Rc<dyn ClientCallFilter>],
    request: &mut FilterRequest<'_>,
) -> (Vec<Box<dyn CallFilter>>, FilterStart) {
    let mut calls = Vec::with_capacity(filters.len());
    let mut delay = Duration::ZERO;
    for filter in filters {
        let mut call = filter.new_call(request.method_path);
        let start = call.start(request);
        calls.push(call);
        delay = delay.saturating_add(start.delay);
        if let Err(status) = start.outcome {
            return (calls, FilterStart::fail(status).after(delay));
        }
    }
    (calls, FilterStart::proceed().after(delay))
}

#[cfg(test)]
mod tests;
