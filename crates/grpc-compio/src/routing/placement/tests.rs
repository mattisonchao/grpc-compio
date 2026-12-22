use super::*;
use crate::metadata::MetadataMap;

/// Every key is where it is.
#[derive(Clone)]
struct Nowhere;

impl Placement for Nowhere {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Here
    }
}

/// Without a `resolve` of its own, a placement places nothing.
#[test]
fn resolve_answers_none_by_default() {
    let metadata = MetadataMap::new();
    let req = RouteRequest::new(None, "/pkg.Svc/M", &metadata);
    let answer = Nowhere.resolve(RouteKey::from(5), &req);
    assert_eq!(crate::rt::block_on(answer), None);
}
