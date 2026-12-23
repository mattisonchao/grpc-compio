//! Builds the shared test helpers (crates/grpc-compio-otel/tests/common)
//! with `otel_histograms`: their reader then registers nanometer's
//! producer, which needs the patched SDK.

fn main() {
    println!("cargo::rustc-cfg=otel_histograms");
}
