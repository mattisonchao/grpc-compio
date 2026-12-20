//! gRPC authorization policy JSON (gRFC A43).

#![no_main]

use grpc_compio::authz::AuthorizationPolicy;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if let Ok(policy) = AuthorizationPolicy::from_json(text) {
        let _ = format!("{policy:?}");
    }
});
