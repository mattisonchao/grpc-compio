//! The filter at work: the per-instance credential caches of a resolver,
//! and the call filter that attaches a cluster's credentials.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use grpc_compio::client::__internal::{FilterRequest, FilterStart, RouteFilter, RouteFilterCall};
use grpc_compio::credentials::PerCallCredentials;
use grpc_compio_google::IdentityTokenCredentials;
use http::Uri;

use super::AudienceCache;

type Cache = Rc<RefCell<AudienceCache<IdentityTokenCredentials>>>;

/// The credential caches of every GCP authentication filter instance of
/// one channel, by instance name: kept across configuration updates, as
/// A83's blackboard, so a new listener or route configuration doesn't
/// fetch every token again.
#[derive(Default)]
pub(crate) struct GcpAuthnState {
    caches: RefCell<HashMap<String, Cache>>,
    /// The metadata server tokens come from, instead of the default (tests).
    metadata_server: Option<Uri>,
}

impl std::fmt::Debug for GcpAuthnState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcpAuthnState")
            .field("instances", &self.caches.borrow().len())
            .finish_non_exhaustive()
    }
}

impl GcpAuthnState {
    /// Tokens come from the metadata server at `uri`.
    #[cfg(test)]
    pub(crate) fn with_metadata_server(uri: Uri) -> Self {
        GcpAuthnState {
            caches: RefCell::default(),
            metadata_server: Some(uri),
        }
    }

    /// The credentials of filter instance `instance` (holding at most
    /// `cache_size` audiences, as its config now says) for `audience`.
    pub(crate) fn credentials(
        &self,
        instance: &str,
        cache_size: u64,
        audience: &str,
    ) -> IdentityTokenCredentials {
        let cache = {
            let mut caches = self.caches.borrow_mut();
            match caches.get(instance) {
                Some(cache) => {
                    // C++ `SetMaxSize`: a config update may change the size.
                    cache.borrow_mut().set_max_size(cache_size);
                    cache.clone()
                }
                None => {
                    let cache = Rc::new(RefCell::new(AudienceCache::new(cache_size)));
                    caches.insert(instance.to_owned(), cache.clone());
                    cache
                }
            }
        };
        let mut cache = cache.borrow_mut();
        cache.get_or_insert_with(audience, |audience| {
            let credentials = IdentityTokenCredentials::new(audience);
            match &self.metadata_server {
                Some(uri) => credentials.metadata_server(uri.clone()),
                None => credentials,
            }
        })
    }

    /// Drops the caches of instances no longer configured: those whose
    /// name, or the name of the composite filter they are nested in (before
    /// the first `/`), isn't in `instances`.
    pub(crate) fn retain(&self, instances: &[&str]) {
        self.caches.borrow_mut().retain(|name, _| {
            let root = name.split('/').next().unwrap_or(name);
            instances.contains(&root)
        });
    }

    /// The instances with a cache.
    #[cfg(test)]
    pub(crate) fn instances(&self) -> Vec<String> {
        let mut names: Vec<_> = self.caches.borrow().keys().cloned().collect();
        names.sort();
        names
    }
}

/// Attaches a cluster's identity-token credentials to each call, as the
/// call's own credentials, which the channel asks after its own once the
/// call has a connection (and only over a secure one).
pub(crate) struct GcpAuthnFilter(pub(crate) IdentityTokenCredentials);

impl RouteFilter for GcpAuthnFilter {
    fn new_call(&self, _path: &str) -> Box<dyn RouteFilterCall> {
        Box::new(GcpAuthnFilter(self.0.clone()))
    }
}

impl RouteFilterCall for GcpAuthnFilter {
    fn start(&mut self, request: &mut FilterRequest<'_>) -> FilterStart {
        // These replace any per-call credentials the application set, as
        // C++ does: gcp_authentication_filter.cc sets the security
        // context's creds to the filter's (grpc/grpc master, lines 115-122).
        request
            .extensions
            .insert(PerCallCredentials::new(self.0.clone()));
        FilterStart::proceed()
    }
}

#[cfg(test)]
mod tests;
