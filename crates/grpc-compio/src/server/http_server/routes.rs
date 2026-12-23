//! The services of an [`HttpServer`](super::HttpServer) by path, and its
//! authentication check.

use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

use super::auth::DynAuthenticate;
use super::service::DynHttpService;

/// The paths an [`HttpServer`](super::HttpServer) serves: exact ones, and
/// prefixes that end in `/`; the longest match wins.
#[derive(Clone, Default)]
pub(in crate::server) struct HttpRoutes {
    exact: HashMap<String, Rc<dyn DynHttpService>>,
    /// Longest first.
    prefixes: Vec<(String, Rc<dyn DynHttpService>)>,
    /// Checks each request before its service is looked up.
    pub(super) authenticate: Option<Rc<dyn DynAuthenticate>>,
}

impl fmt::Debug for HttpRoutes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut paths: Vec<&str> = self.exact.keys().map(String::as_str).collect();
        paths.extend(self.prefixes.iter().map(|(path, _)| path.as_str()));
        paths.sort_unstable();
        f.debug_struct("HttpRoutes")
            .field("paths", &paths)
            .field("authenticate", &self.authenticate.is_some())
            .finish()
    }
}

impl HttpRoutes {
    /// Adds `service` at `path`: an error for a path without a leading `/`,
    /// or one added already.
    pub(super) fn add(
        &mut self,
        path: &str,
        service: Rc<dyn DynHttpService>,
    ) -> Result<(), String> {
        if !path.starts_with('/') {
            return Err(format!(
                "HttpServer::add_service: the path {path:?} must start with `/`"
            ));
        }
        let taken = self.exact.contains_key(path) || self.prefixes.iter().any(|(p, _)| p == path);
        if taken {
            return Err(format!(
                "HttpServer::add_service: the path {path:?} has a service already"
            ));
        }
        if path.ends_with('/') {
            let at = self
                .prefixes
                .partition_point(|(p, _)| p.len() >= path.len());
            self.prefixes.insert(at, (path.to_owned(), service));
        } else {
            self.exact.insert(path.to_owned(), service);
        }
        Ok(())
    }

    /// The service of `path`: the one added at it, else the one at its
    /// longest prefix.
    pub(super) fn find(&self, path: &str) -> Option<&Rc<dyn DynHttpService>> {
        self.exact.get(path).or_else(|| {
            let (_, service) = self
                .prefixes
                .iter()
                .find(|(p, _)| path.starts_with(p.as_str()))?;
            Some(service)
        })
    }
}

#[cfg(test)]
mod tests;
