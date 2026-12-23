use bytes::Bytes;

use super::*;
use crate::rt;

#[test]
fn bodies_of_bytes_read_whole_once() {
    rt::test(|| async {
        let mut body = HttpBody::from("hello");
        assert_eq!(body.size_hint(), Some(5));
        assert!(!body.is_end_stream());
        let piece = body.data().await.expect("a piece").expect("no error");
        assert_eq!(piece, Bytes::from_static(b"hello"));
        assert!(body.data().await.is_none());
        assert!(body.is_end_stream());
        assert_eq!(body.size_hint(), Some(0));
    });
}

#[test]
fn every_kind_of_bytes_makes_a_body() {
    rt::test(|| async {
        let bodies = [
            HttpBody::from(Bytes::from_static(b"ab")),
            HttpBody::from(String::from("ab")),
            HttpBody::from("ab"),
            HttpBody::from(b"ab".to_vec()),
        ];
        for body in bodies {
            assert_eq!(body.collect(2).await.expect("within the limit"), "ab");
        }
        assert_eq!(HttpBody::empty().collect(0).await.expect("empty"), "");
        assert_eq!(HttpBody::default().size_hint(), Some(0));
        assert_eq!(format!("{:?}", HttpBody::from("abc")), "HttpBody(3)");
    });
}

#[test]
fn a_body_over_the_limit_fails_to_collect() {
    rt::test(|| async {
        let over = HttpBody::from("abc").collect(2).await.expect_err("over");
        assert!(
            matches!(over, HttpBodyError::TooLarge { limit: 2 }),
            "{over:?}"
        );
        assert_eq!(
            over.to_string(),
            "the body is longer than its limit of 2 bytes"
        );
    });
}
