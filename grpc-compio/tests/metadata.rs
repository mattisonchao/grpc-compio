//! Metadata behaviour the transport relies on.

use grpc_compio::metadata::{BinaryMetadataValue, MetadataMap, MetadataValue};

#[test]
fn bin_value_accepts_padded_and_unpadded() {
    // gRPC requires decoders to accept both forms.
    for raw in ["AQI", "AQI="] {
        let mut h = http::HeaderMap::new();
        h.insert("x-bin", raw.parse().unwrap());
        let m = MetadataMap::from_headers(h);
        let v = m.get_bin("x-bin").unwrap().to_bytes().unwrap();
        assert_eq!(v.as_ref(), &[1u8, 2], "{raw}");
    }
}

#[test]
fn bin_round_trip() {
    let mut m = MetadataMap::new();
    m.insert_bin("trace-bin", BinaryMetadataValue::from_bytes(&[0, 255, 7]));
    let back = MetadataMap::from_headers(m.into_headers());
    let v = back.get_bin("trace-bin").unwrap().to_bytes().unwrap();
    assert_eq!(v.as_ref(), &[0u8, 255, 7]);
}

#[test]
fn ascii_round_trip() {
    let mut m = MetadataMap::new();
    m.insert("x-user", MetadataValue::from_static("alice"));
    m.append("x-user", MetadataValue::from_static("bob"));
    let back = MetadataMap::from_headers(m.into_headers());
    let all: Vec<_> = back
        .get_all("x-user")
        .iter()
        .map(|v| v.to_str().unwrap().to_owned())
        .collect();
    assert_eq!(all, ["alice", "bob"]);
}
