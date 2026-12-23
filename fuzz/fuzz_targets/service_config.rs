//! Service config JSON: validation, then the load-balancing policy it
//! selects, from the default registry and from xDS's.

#![no_main]

use std::rc::Rc;

use grpc_compio::client::__internal::Registry;
use grpc_compio::client::service_config::ServiceConfig;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let Ok(config) = text.parse::<ServiceConfig>() else {
        return;
    };
    let _ = Registry::default().select(&config);
    let _ = grpc_compio_xds::lb::registry(Rc::default()).select(&config);
});
