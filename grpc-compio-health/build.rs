//! Generates the `grpc.health.v1` messages, server and client from the
//! vendored proto.

fn main() -> std::io::Result<()> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    grpc_compio_build::configure()
        .build_client(std::env::var_os("CARGO_FEATURE_CLIENT").is_some())
        .build_server(std::env::var_os("CARGO_FEATURE_SERVER").is_some())
        .file_descriptor_set_path(out.join("grpc_health_v1.bin"))
        .compile_protos(&["proto/grpc/health/v1/health.proto"], &["proto"])
}
