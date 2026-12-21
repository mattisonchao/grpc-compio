use std::time::Duration;

use grpc_compio::metadata::MetadataValue;

use super::*;

const A: &str = "10.0.0.1:80";
const B: &str = "10.0.0.2:80";

fn filter() -> SessionFilter {
    SessionFilter::new(
        SessionCookie {
            name: "grpc-session".into(),
            path: "/".into(),
            ttl: Some(Duration::from_secs(60)),
        },
        "c1",
    )
}

/// Starts a call with `cookie`, lets the picker "pick" `served_by`, and
/// returns its override host and the response's `set-cookie`.
fn run(cookie: Option<&str>, served_by: &str) -> (Option<OverrideHost>, Option<String>) {
    let mut call = filter().new_call("/a.B/C");
    let mut md = MetadataMap::new();
    md.insert("cookie", MetadataValue::from_static("other=1"));
    if let Some(c) = cookie {
        md.append("cookie", MetadataValue::try_from(c).unwrap());
    }
    let mut ext = http::Extensions::new();
    let start = call.start(&mut FilterRequest::new("/a.B/C", &mut md, &mut ext));
    assert!(start.outcome().is_ok());
    let host = ext.get::<OverrideHost>().cloned();
    ext.get::<PickedHost>()
        .expect("a slot for the picker")
        .set(&[served_by.parse().unwrap()]);
    let mut headers = MetadataMap::new();
    call.on_response_headers(&mut headers).unwrap();
    let set = headers
        .get("set-cookie")
        .map(|v| v.to_str().unwrap().to_owned());
    (host, set)
}

#[test]
fn sets_then_reuses_the_cookie() {
    let (host, set) = run(None, A);
    assert_eq!(host, None);
    let set = set.expect("a new session's cookie");
    let cookie = set.split(';').next().unwrap();
    // The cookie overrides the host, and the same endpoint sets none.
    assert_eq!(run(Some(cookie), A), (Some(OverrideHost(A.into())), None));
    // Served elsewhere (its endpoint went away): the session moves.
    let (host, moved) = run(Some(cookie), B);
    assert_eq!(host, Some(OverrideHost(A.into())));
    let moved = moved.expect("a moved session's cookie");
    let s = from_request([moved.split(';').next().unwrap()], "grpc-session").unwrap();
    assert_eq!(
        (s.addresses, s.cluster.as_str()),
        (vec![B.parse().unwrap()], "c1")
    );
}
