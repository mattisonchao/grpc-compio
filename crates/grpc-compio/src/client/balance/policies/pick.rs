use std::rc::Rc;

use super::attributes::{OverrideHost, RequestHash};
use super::labels::{LOCALITY_LABEL, OptionalLabels};
use super::{CallTracker, EndpointId};
use crate::Status;
use crate::metadata::MetadataMap;

/// The call a picker picks for.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub struct PickArgs<'a> {
    /// The method: `/package.Service/Method`.
    pub path: &'a str,
    /// The call's metadata.
    pub metadata: &'a MetadataMap,
    /// The call's request extensions: per-call attributes for the pick,
    /// such as a [`RequestHash`] or an [`OverrideHost`].
    pub extensions: &'a http::Extensions,
}

impl<'a> PickArgs<'a> {
    /// The arguments of a pick for a call to `path`.
    pub fn new(path: &'a str, metadata: &'a MetadataMap, extensions: &'a http::Extensions) -> Self {
        PickArgs {
            path,
            metadata,
            extensions,
        }
    }

    /// The request hash for ring_hash, when the call's config chose one.
    pub fn hash(&self) -> Option<u64> {
        self.extensions.get::<RequestHash>().map(|h| h.0)
    }

    /// The host a stateful session asks for (gRFC A55), if any.
    pub fn override_host(&self) -> Option<&OverrideHost> {
        self.extensions.get::<OverrideHost>()
    }
}

/// What a pick decided.
#[derive(Debug)]
pub enum PickResult {
    /// Use this endpoint.
    Ready(Picked),
    /// Wait for the next picker.
    Queue,
    /// Wait for the next picker, and connect this endpoint if it is idle.
    Connect(EndpointId),
    /// Wait for the next picker, and call [`LoadBalancer::exit_idle`](super::LoadBalancer::exit_idle).
    ExitIdle,
    /// Fail the call, unless it waits for ready.
    Fail(Status),
    /// Fail the call even if it waits for ready: a drop the policy
    /// decided on, such as grpclb's drop entries. gRPC C++ fails drops
    /// the same way.
    Drop(Status),
}

/// The endpoint a call goes to, and what to tell when it ends.
#[derive(Debug)]
pub struct Picked {
    /// The endpoint.
    pub endpoint: EndpointId,
    /// Finished with the call's outcome when it ends.
    pub tracker: CallTracker,
    /// Metadata the picker adds to the call.
    metadata: Option<MetadataMap>,
    /// The `:authority` the picker gives the call.
    authority: Option<http::uri::Authority>,
    /// The optional labels of the attempt's metrics, the locality among
    /// them.
    labels: OptionalLabels,
}

impl Picked {
    /// A pick of `endpoint` with no tracking.
    pub fn new(endpoint: EndpointId) -> Self {
        Picked {
            endpoint,
            tracker: CallTracker::default(),
            metadata: None,
            authority: None,
            labels: OptionalLabels::default(),
        }
    }

    /// Sends this attempt of the call with `authority` as its `:authority`,
    /// in place of the channel's, as xDS authority rewriting does (gRFC
    /// A81). A call's own
    /// [`Request::set_authority`](crate::Request::set_authority) still wins.
    ///
    /// Over TLS, the server's certificate must be valid for the authority's
    /// host, or the attempt fails with UNAUTHENTICATED; TLS that checks the
    /// server with a `server_name_check` (xDS's SAN matchers) checks no host
    /// names, so it lets any authority through.
    pub fn with_authority(mut self, authority: http::uri::Authority) -> Self {
        self.authority = Some(authority);
        self
    }

    /// The `:authority` the picker gives the call, if any.
    pub fn authority(&self) -> Option<&http::uri::Authority> {
        self.authority.as_ref()
    }

    /// Takes the `:authority` the picker gives the call.
    pub(crate) fn take_authority(&mut self) -> Option<http::uri::Authority> {
        self.authority.take()
    }

    /// Names the locality of the endpoint, as gRFC A78's `grpc.lb.locality`
    /// label (see [`locality_label`](super::locality_label)): the optional
    /// label [`LOCALITY_LABEL`](super::LOCALITY_LABEL), as
    /// [`with_label`](Self::with_label) sets it. xDS's cluster policy names
    /// it.
    pub fn with_locality(self, locality: Rc<str>) -> Self {
        self.with_label(LOCALITY_LABEL, locality)
    }

    /// The locality named with [`with_locality`](Self::with_locality).
    pub fn locality(&self) -> Option<&str> {
        self.label(LOCALITY_LABEL)
    }

    /// Gives the call attempt the optional label `key` = `value`: gRFC
    /// A66's optional labels, such as A78's `grpc.lb.locality` and A89's
    /// `grpc.lb.backend_service`. When the attempt's stream opens, its
    /// observers hear each label
    /// ([`CallSpan::on_optional_label`](crate::service::CallSpan::on_optional_label)),
    /// and a metrics observer records the ones it was asked to. Setting a
    /// key again replaces its value, so a parent policy can add labels to,
    /// or override labels of, its child's pick.
    pub fn with_label(mut self, key: &'static str, value: impl Into<Rc<str>>) -> Self {
        self.labels.set(key, value.into());
        self
    }

    /// The value of the optional label `key`, if the pick set it.
    pub fn label(&self, key: &str) -> Option<&str> {
        self.labels.get(key)
    }

    /// Each optional label of the pick, as `(key, value)`, in the order
    /// they were first set.
    pub fn labels(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.labels.iter()
    }

    /// Takes the optional labels of the pick.
    pub(crate) fn take_labels(&mut self) -> OptionalLabels {
        std::mem::take(&mut self.labels)
    }

    /// Adds `metadata` to the call: its entries go into the request's
    /// headers before the call goes out, replacing the call's own entries
    /// of the same keys (as RLS adds `x-google-rls-data`).
    pub fn with_metadata(mut self, metadata: MetadataMap) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// The metadata the picker adds to the call, if any.
    pub fn metadata(&self) -> Option<&MetadataMap> {
        self.metadata.as_ref()
    }

    /// Takes the metadata the picker adds to the call.
    pub(crate) fn take_metadata(&mut self) -> Option<MetadataMap> {
        self.metadata.take()
    }
}
