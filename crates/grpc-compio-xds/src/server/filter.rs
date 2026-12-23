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
use grpc_compio::server::__internal::CallFilter;
use grpc_compio::server::IncomingCall;

use super::listener::{ServerFilterConfig, ServerHttpConnectionManager};
use super::rbac::RbacConfig;
use crate::resource::composite::Chosen;
use crate::resource::filter::{CompositeConfig, FilterOverride, HttpFilterConfig};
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
    /// The RBAC and composite filters, by instance name, in order.
    filters: Vec<(String, Step)>,
}

/// A filter of the chain that acts on calls.
enum Step {
    Rbac(RbacConfig),
    Composite(CompositeConfig),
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
        let filters = hcm
            .http_filters
            .iter()
            .filter_map(|f| match &f.config {
                ServerFilterConfig::Rbac(c) => Some((f.name.clone(), Step::Rbac(c.clone()))),
                ServerFilterConfig::Composite(c) => {
                    Some((f.name.clone(), Step::Composite(c.clone())))
                }
                _ => None,
            })
            .collect();
        ChainFilter { routes, filters }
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
        for (name, step) in &self.filters {
            let over = route
                .filter_overrides
                .get(name)
                .or_else(|| vhost.filter_overrides.get(name));
            match (step, over) {
                // Disabled on this route.
                (_, Some(FilterOverride::Disabled)) => {}
                (Step::Rbac(_), Some(FilterOverride::Config(HttpFilterConfig::Rbac(o)))) => {
                    rbac(o, call)?;
                }
                (
                    Step::Composite(_),
                    Some(FilterOverride::Config(HttpFilterConfig::Composite(o))),
                ) => composite(o, call)?,
                // No override of the filter's kind: its own config.
                (Step::Rbac(c), _) => rbac(c, call)?,
                (Step::Composite(c), _) => composite(c, call)?,
            }
        }
        Ok(())
    }
}

fn rbac(config: &RbacConfig, call: &IncomingCall<'_>) -> Result<(), Status> {
    match &config.policy {
        Some(policy) => policy.check(call),
        None => Ok(()),
    }
}

/// Runs a composite filter (gRFC A103): the filters its matcher picks for
/// the call, which servers must support.
fn composite(config: &CompositeConfig, call: &IncomingCall<'_>) -> Result<(), Status> {
    let header = |name: &str| header_value(call, name);
    match config.choose(&header, &mut grpc_compio::rt::random_u64) {
        Chosen::Skip => Ok(()),
        Chosen::NoMatch => Err(Status::unavailable("the composite filter matched nothing")),
        Chosen::Run(filters) => {
            for (name, filter) in filters {
                match filter {
                    HttpFilterConfig::Rbac(c) => rbac(c, call)?,
                    HttpFilterConfig::Composite(c) => composite(c, call)?,
                    _ => {
                        return Err(Status::unavailable(format!(
                            "the composite filter picked {name:?}, which servers don't support"
                        )));
                    }
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests;
