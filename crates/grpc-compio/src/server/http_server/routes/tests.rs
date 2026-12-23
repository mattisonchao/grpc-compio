use std::rc::Rc;

use http::{Request, Response};

use super::*;
use crate::rt;
use crate::server::HttpBody;

/// A service that answers with its own name.
fn named(name: &'static str) -> Rc<dyn DynHttpService> {
    Rc::new(async move |_: Request<HttpBody>| Response::new(HttpBody::from(name)))
}

/// The name of the service `path` goes to, if any.
async fn served_by(routes: &HttpRoutes, path: &str) -> Option<String> {
    let service = routes.find(path)?;
    let body = service
        .call(Request::new(HttpBody::empty()))
        .await
        .into_body();
    let bytes = body.collect(64).await.expect("a short body");
    Some(String::from_utf8(bytes.to_vec()).expect("a name"))
}

#[test]
fn exact_paths_and_prefixes_take_their_requests() {
    rt::test(|| async {
        let mut routes = HttpRoutes::default();
        routes
            .add("/metrics", named("metrics"))
            .expect("a new path");
        routes.add("/shards/", named("shards")).expect("a new path");
        routes
            .add("/shards/admin/", named("admin"))
            .expect("a new path");
        routes.add("/", named("root")).expect("a new path");
        let served = async |path| served_by(&routes, path).await;
        assert_eq!(served("/metrics").await.as_deref(), Some("metrics"));
        // The longest prefix wins, whatever order they came in.
        assert_eq!(served("/shards/7").await.as_deref(), Some("shards"));
        assert_eq!(served("/shards/admin/x").await.as_deref(), Some("admin"));
        // `/metrics` is exact: what is below it goes to the root prefix.
        assert_eq!(served("/metrics/x").await.as_deref(), Some("root"));
        assert_eq!(served("/shards").await.as_deref(), Some("root"));
    });
}

#[test]
fn no_match_is_none() {
    let mut routes = HttpRoutes::default();
    routes
        .add("/metrics", named("metrics"))
        .expect("a new path");
    assert!(routes.find("/other").is_none());
    assert!(routes.find("/metrics/").is_none());
}

#[test]
fn a_path_twice_or_without_a_slash_is_refused() {
    let mut routes = HttpRoutes::default();
    routes.add("/a", named("a")).expect("a new path");
    routes.add("/b/", named("b")).expect("a new path");
    let twice = routes.add("/a", named("again")).expect_err("taken");
    assert!(twice.contains("has a service already"), "{twice}");
    let prefix_twice = routes.add("/b/", named("again")).expect_err("taken");
    assert!(
        prefix_twice.contains("has a service already"),
        "{prefix_twice}"
    );
    let relative = routes
        .add("metrics", named("m"))
        .expect_err("no leading slash");
    assert!(relative.contains("must start with `/`"), "{relative}");
    assert!(
        format!("{routes:?}").contains(r#"paths: ["/a", "/b/"]"#),
        "{routes:?}"
    );
}
