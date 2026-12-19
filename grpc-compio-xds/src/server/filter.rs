//! What a filter chain does to each call ([gRFC A36], [gRFC A41]): pick
//! the virtual host by `:authority` and the first matching route, which
//! must have a `non_forwarding_action`, then run the RBAC filters in order,
//! each with the most specific override (route, then virtual host).
//! Anything missing fails the call with `UNAVAILABLE`.
//!
//! [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md
//! [gRFC A41]: https://github.com/grpc/proposal/blob/master/A41-xds-rbac.md

use std::cell::RefCell;
use std::rc::Rc;

use grpc_compio::Status;
use grpc_compio::transport::{CallFilter, IncomingCall};

use super::listener::{ServerFilterConfig, ServerHttpConnectionManager};
use super::rbac::RbacConfig;
use crate::resource::filter::{FilterOverride, HttpFilterConfig};
use crate::resource::listener::RouteSource;
use crate::resource::route::{Route, RouteConfiguration};

/// What a server knows of an RDS resource: published by the server's
/// driver, read by the filters of its chains.
#[derive(Debug, Clone, Default)]
pub(crate) enum Rds {
    /// Nothing yet.
    #[default]
    Pending,
    /// The current routes.
    Ready(Rc<RouteConfiguration>),
    /// Missing or invalid, with why.
    Unavailable(Rc<str>),
}

/// The published state of one RDS resource.
pub(crate) type RdsCell = Rc<RefCell<Rds>>;

/// Where a chain's routes come from.
enum Routes {
    Inline(Rc<RouteConfiguration>),
    Rds { name: String, cell: RdsCell },
}

/// The call filter of one filter chain.
pub(crate) struct ChainFilter {
    routes: Routes,
    /// The RBAC filters, by instance name, in order.
    rbac: Vec<(String, RbacConfig)>,
}

impl ChainFilter {
    /// The filter of a chain with `hcm`; `rds` gives the cell of an RDS
    /// name.
    pub(crate) fn new(
        hcm: &ServerHttpConnectionManager,
        rds: impl FnOnce(&str) -> RdsCell,
    ) -> Self {
        let routes = match &hcm.routes {
            RouteSource::Inline(rc) => Routes::Inline(Rc::new(rc.clone())),
            RouteSource::Rds(name) => Routes::Rds {
                name: name.clone(),
                cell: rds(name),
            },
        };
        let rbac = hcm
            .http_filters
            .iter()
            .filter_map(|f| match &f.config {
                ServerFilterConfig::Rbac(c) => Some((f.name.clone(), c.clone())),
                _ => None,
            })
            .collect();
        ChainFilter { routes, rbac }
    }

    fn route_config(&self) -> Result<Rc<RouteConfiguration>, Status> {
        match &self.routes {
            Routes::Inline(rc) => Ok(rc.clone()),
            Routes::Rds { name, cell } => match &*cell.borrow() {
                Rds::Ready(rc) => Ok(rc.clone()),
                Rds::Pending => Err(Status::unavailable(format!(
                    "route configuration {name:?} is not loaded yet"
                ))),
                Rds::Unavailable(why) => Err(Status::unavailable(format!(
                    "route configuration {name:?} is unavailable: {why}"
                ))),
            },
        }
    }
}

/// The value of header `name` as route matching sees it: every value
/// joined by `,`; `None` when absent or not text.
fn header_value(call: &IncomingCall<'_>, name: &str) -> Option<String> {
    if name == ":authority" || name == "host" {
        return call.authority().map(str::to_owned);
    }
    if name == ":path" {
        return Some(call.path().to_owned());
    }
    let mut values = call.headers().get_all(name).iter();
    let mut joined = values.next()?.to_str().ok()?.to_owned();
    for value in values {
        joined.push(',');
        joined.push_str(value.to_str().ok()?);
    }
    Some(joined)
}

fn route_matches(route: &Route, call: &IncomingCall<'_>) -> bool {
    let m = &route.matcher;
    m.matches_path(call.path())
        && m.headers
            .iter()
            .all(|h| h.matches(header_value(call, &h.name).as_deref()))
        && m.fraction_per_million
            .is_none_or(|share| grpc_compio::rt::random_u64() % 1_000_000 < u64::from(share))
}

impl CallFilter for ChainFilter {
    fn check(&self, call: &IncomingCall<'_>) -> Result<(), Status> {
        let rc = self.route_config()?;
        let authority = call.authority().unwrap_or_default();
        let vhost = rc.find_virtual_host(authority).ok_or_else(|| {
            Status::unavailable(format!("no virtual host for authority {authority:?}"))
        })?;
        let route = vhost
            .routes
            .iter()
            .find(|r| route_matches(r, call))
            .ok_or_else(|| Status::unavailable("the call matched no route"))?;
        if !route.non_forwarding_action {
            return Err(Status::unavailable(
                "the matched route is not a non-forwarding route",
            ));
        }
        for (name, config) in &self.rbac {
            let config = match route
                .filter_overrides
                .get(name)
                .or_else(|| vhost.filter_overrides.get(name))
            {
                Some(FilterOverride::Config(HttpFilterConfig::Rbac(o))) => o,
                // Disabled on this route.
                Some(FilterOverride::Disabled) => continue,
                // Not an RBAC override: the filter's own config.
                Some(_) | None => config,
            };
            if let Some(policy) = &config.policy {
                policy.check(call)?;
            }
        }
        Ok(())
    }
}
