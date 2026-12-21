use super::*;
use crate::metadata::MetadataValue;

#[derive(Clone, Debug, PartialEq)]
struct Marker(&'static str);

#[test]
fn protocol_headers_never_leave_through_metadata() {
    let mut reply = Response::new(());
    let md = reply.metadata_mut();
    md.insert("grpc-status", MetadataValue::from_static("0"));
    md.insert("grpc-message", MetadataValue::from_static("spoofed"));
    md.insert("content-type", MetadataValue::from_static("text/plain"));
    md.insert("x-request-id", MetadataValue::from_static("abc"));

    let http = reply.into_http();
    assert_eq!(http.version(), http::Version::HTTP_2);
    let names: Vec<_> = http.headers().keys().map(|k| k.as_str()).collect();
    assert_eq!(names, ["x-request-id"]);
}

#[test]
fn http_round_trip_keeps_headers_and_extensions() {
    let mut http = http::Response::new(41u32);
    http.headers_mut()
        .insert("x-shard", http::HeaderValue::from_static("eu-1"));
    http.extensions_mut().insert(Marker("kept"));

    let reply = Response::from_http(http).map(|n| n + 1);
    assert_eq!(reply.metadata().get("x-shard").unwrap(), "eu-1");
    assert_eq!(reply.extensions().get::<Marker>(), Some(&Marker("kept")));

    let (md, msg, ext) = reply.into_parts();
    assert_eq!(msg, 42);
    let rebuilt = Response::from_parts(md, msg, ext).into_http();
    assert_eq!(rebuilt.headers()["x-shard"], "eu-1");
    assert_eq!(rebuilt.extensions().get::<Marker>(), Some(&Marker("kept")));
}

#[test]
fn disable_compression_records_an_override() {
    let mut reply = Response::from(5);
    assert!(reply.extensions().is_empty());
    reply.disable_compression();
    assert!(
        reply
            .extensions()
            .get::<crate::codec::SingleMessageCompressionOverride>()
            .is_some()
    );
}
