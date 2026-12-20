use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

use super::{DynService, NamedService, Service};

/// A set of services, without server settings: build it in one place and
/// add it to a server with [`Router::add_routes`] or [`Server::add_routes`].
///
/// As tonic's `Routes`. A later service with the same name replaces an
/// earlier one, here and when the routes are added to a router.
///
/// ```
/// use grpc_compio::Status;
/// use grpc_compio::server::{Call, NamedService, Routes, Server, Service};
///
/// struct Greeter;
/// impl NamedService for Greeter {
///     const NAME: &'static str = "helloworld.Greeter";
/// }
/// impl Service for Greeter {
///     async fn call(&self, _call: Call) -> Status {
///         Status::unimplemented("")
///     }
/// }
///
/// let routes = Routes::new(Greeter);
/// let router = Server::builder().add_routes(routes);
/// ```
///
/// [`Router::add_routes`]: super::Router::add_routes
/// [`Server::add_routes`]: super::Server::add_routes
#[derive(Default, Clone)]
pub struct Routes {
    pub(super) services: HashMap<&'static str, Rc<dyn DynService>>,
    pub(super) fallback: Option<Rc<dyn DynService>>,
}

impl fmt::Debug for Routes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.services.keys().collect();
        names.sort();
        f.debug_struct("Routes")
            .field("services", &names)
            .field("fallback", &self.fallback.is_some())
            .finish()
    }
}

impl Routes {
    /// Routes with one service.
    pub fn new<S: NamedService + Service>(service: S) -> Routes {
        Routes::default().add_service(service)
    }

    /// A builder that adds services through `&mut self`, for code that adds
    /// them in a loop or behind conditions.
    pub fn builder() -> RoutesBuilder {
        RoutesBuilder::default()
    }

    /// Adds a service.
    pub fn add_service<S: NamedService + Service>(mut self, service: S) -> Routes {
        self.services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Adds `service` if it is `Some`.
    pub fn add_optional_service<S: NamedService + Service>(self, service: Option<S>) -> Routes {
        match service {
            Some(service) => self.add_service(service),
            None => self,
        }
    }

    /// Adds `service` under `name` (`package.Service`): see
    /// [`Router::add_service_named`](super::Router::add_service_named).
    pub fn add_service_named(mut self, name: &'static str, service: impl Service) -> Routes {
        self.services.insert(name, Rc::new(service));
        self
    }

    /// Serves with `service` every call no service takes: see
    /// [`Router::fallback`](super::Router::fallback).
    pub fn fallback(mut self, service: impl Service) -> Routes {
        self.fallback = Some(Rc::new(service));
        self
    }

    /// Whether there are no services and no fallback.
    pub fn is_empty(&self) -> bool {
        self.services.is_empty() && self.fallback.is_none()
    }
}

/// Builds [`Routes`] through `&mut self`, as tonic's `RoutesBuilder`.
///
/// ```
/// use grpc_compio::Status;
/// use grpc_compio::server::{Call, NamedService, Routes, Server, Service};
///
/// struct Admin;
/// impl NamedService for Admin {
///     const NAME: &'static str = "pkg.Admin";
/// }
/// impl Service for Admin {
///     async fn call(&self, _call: Call) -> Status {
///         Status::unimplemented("")
///     }
/// }
///
/// let with_admin = true;
/// let mut builder = Routes::builder();
/// if with_admin {
///     builder.add_service(Admin);
/// }
/// let router = Server::builder().add_routes(builder.routes());
/// ```
#[derive(Debug, Default, Clone)]
pub struct RoutesBuilder {
    routes: Routes,
}

impl RoutesBuilder {
    /// Adds a service.
    pub fn add_service<S: NamedService + Service>(&mut self, service: S) -> &mut RoutesBuilder {
        self.routes.services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Adds `service` under `name` (`package.Service`).
    pub fn add_service_named(
        &mut self,
        name: &'static str,
        service: impl Service,
    ) -> &mut RoutesBuilder {
        self.routes.services.insert(name, Rc::new(service));
        self
    }

    /// Serves with `service` every call no service takes.
    pub fn fallback(&mut self, service: impl Service) -> &mut RoutesBuilder {
        self.routes.fallback = Some(Rc::new(service));
        self
    }

    /// The routes built so far.
    pub fn routes(self) -> Routes {
        self.routes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Status;
    use crate::server::Call;

    struct A;
    impl NamedService for A {
        const NAME: &'static str = "pkg.A";
    }
    impl Service for A {
        async fn call(&self, _call: Call) -> Status {
            Status::ok("")
        }
    }

    #[test]
    fn routes_collect_services_and_a_fallback() {
        assert!(Routes::default().is_empty());
        let routes = Routes::new(A)
            .add_optional_service(None::<A>)
            .add_service_named("pkg.B", A);
        assert!(!routes.is_empty());
        assert_eq!(
            format!("{routes:?}"),
            r#"Routes { services: ["pkg.A", "pkg.B"], fallback: false }"#
        );
        let routes = Routes::default().add_optional_service(Some(A)).fallback(A);
        assert_eq!(
            format!("{routes:?}"),
            r#"Routes { services: ["pkg.A"], fallback: true }"#
        );
        assert!(!Routes::default().fallback(A).is_empty());
    }

    #[test]
    fn the_builder_adds_through_mut() {
        let mut builder = Routes::builder();
        builder
            .add_service(A)
            .add_service_named("pkg.C", A)
            .fallback(A);
        let routes = builder.clone().routes();
        assert_eq!(
            format!("{builder:?}"),
            r#"RoutesBuilder { routes: Routes { services: ["pkg.A", "pkg.C"], fallback: true } }"#
        );
        assert_eq!(routes.services.len(), 2);
    }
}
