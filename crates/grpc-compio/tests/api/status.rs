//! Status encoding as gRPC's HTTP/2 protocol spec defines it.

use grpc_compio::{Code, Status};

fn headers(s: &Status) -> http::HeaderMap {
    let mut h = http::HeaderMap::new();
    s.add_header(&mut h).unwrap();
    h
}

#[test]
fn message_percent_round_trip() {
    let s = Status::new(Code::Internal, "héllo\n100%");
    let back = Status::from_header_map(&headers(&s)).unwrap();
    assert_eq!(back.code(), Code::Internal);
    assert_eq!(back.message(), "héllo\n100%");
}

#[test]
fn message_bad_percent_is_lenient() {
    let mut h = http::HeaderMap::new();
    h.insert("grpc-status", "13".parse().unwrap());
    h.insert("grpc-message", "%zz".parse().unwrap());
    assert_eq!(Status::from_header_map(&h).unwrap().message(), "%zz");
}

/// As gRPC C++ reads `grpc-status`: a number gRPC doesn't define is
/// UNKNOWN and keeps the peer's message; a value that isn't a valid number
/// is INTERNAL with a message of its own; a number written with a sign,
/// leading zeros or spaces is still that code.
#[test]
fn unknown_status_code_maps_to_unknown_and_a_non_number_to_internal() {
    for (v, code) in [
        ("99", Code::Unknown),
        ("01", Code::Cancelled),
        ("+5", Code::NotFound),
        (" 7 ", Code::PermissionDenied),
        ("abc", Code::Internal),
        ("-1", Code::Internal),
        ("", Code::Internal),
        ("2147483647", Code::Internal),
    ] {
        let mut h = http::HeaderMap::new();
        h.insert("grpc-status", v.parse().unwrap());
        h.insert("grpc-message", "why".parse().unwrap());
        h.insert("grpc-status-details-bin", "AQI=".parse().unwrap());
        h.insert("x-other", "1".parse().unwrap());
        let status = Status::from_header_map(&h).unwrap();
        assert_eq!(status.code(), code, "{v:?}");
        assert_eq!(status.metadata().get("x-other").unwrap(), "1", "{v:?}");
        if code == Code::Internal {
            assert_ne!(status.message(), "why", "{v:?}");
            assert!(
                status.message().contains("grpc-status"),
                "{v:?}: {status:?}"
            );
            assert!(status.details().is_empty(), "{v:?}");
        } else {
            assert_eq!(status.message(), "why", "{v:?}");
            assert_eq!(status.details(), [1, 2], "{v:?}");
        }
    }
}

#[test]
fn missing_grpc_status_is_none() {
    assert!(Status::from_header_map(&http::HeaderMap::new()).is_none());
}

#[test]
fn details_round_trip() {
    let details = bytes::Bytes::from_static(&[1, 2, 3, 250, 0]);
    let s = Status::with_details(Code::NotFound, "x", details.clone());
    let back = Status::from_header_map(&headers(&s)).unwrap();
    assert_eq!(back.details(), details.as_ref());
}

#[test]
fn every_code_round_trips() {
    for i in 0..=16 {
        let code = Code::from(i);
        let back = Status::from_header_map(&headers(&Status::new(code, ""))).unwrap();
        assert_eq!(back.code(), code);
    }
}
