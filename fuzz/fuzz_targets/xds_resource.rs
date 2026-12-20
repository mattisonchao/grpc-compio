//! xDS resources: decoding and validating a Listener, RouteConfiguration,
//! Cluster or ClusterLoadAssignment as a response carries it.
//!
//! Input: byte 0 bits 0-1 pick the type, bit 2 wraps it in a `Resource`,
//! bit 3 trusts the server, bit 4 names certificate providers; the rest is
//! the resource's protobuf.

#![no_main]

use grpc_compio_xds::fuzzing::decode;
use grpc_compio_xds::resource::ResourceType;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&flags, bytes)) = data.split_first() else {
        return;
    };
    let ty = ResourceType::ALL[usize::from(flags & 3)];
    let providers: &[&str] = if flags & 16 != 0 { &["default", "google_cloud_private_spiffe"] } else { &[] };
    let _ = decode(ty, bytes, flags & 4 != 0, flags & 8 != 0, providers);
});
