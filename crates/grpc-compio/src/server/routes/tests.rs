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
