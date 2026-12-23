use http::StatusCode;
use http::header::WWW_AUTHENTICATE;

use super::*;

#[test]
fn refusals_map_to_http_statuses() {
    let cases = [
        (Status::permission_denied("no"), StatusCode::FORBIDDEN),
        (
            Status::unavailable("later"),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (Status::internal("oops"), StatusCode::INTERNAL_SERVER_ERROR),
        (
            Status::not_found("hidden"),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ];
    for (status, code) in cases {
        let answer = refusal(&status);
        assert_eq!(answer.status(), code, "{status:?}");
        assert!(answer.headers().get(WWW_AUTHENTICATE).is_none());
        assert_eq!(answer.into_body().size_hint(), Some(0));
    }
}

#[test]
fn unauthenticated_is_401_with_a_challenge() {
    let plain = refusal(&Status::unauthenticated("who are you"));
    assert_eq!(plain.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(plain.headers()[WWW_AUTHENTICATE], "Bearer");
    let mut status = Status::unauthenticated("who are you");
    status.metadata_mut().insert(
        "www-authenticate",
        r#"Basic realm="ops""#.parse().expect("ascii"),
    );
    let custom = refusal(&status);
    assert_eq!(custom.headers()[WWW_AUTHENTICATE], r#"Basic realm="ops""#);
}
