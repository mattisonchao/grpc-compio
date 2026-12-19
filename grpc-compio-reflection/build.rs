//! Generates the `grpc.reflection.v1` and `grpc.reflection.v1alpha`
//! messages, servers and clients from the vendored protos.

fn main() -> std::io::Result<()> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    for version in ["v1", "v1alpha"] {
        grpc_compio_build::configure()
            .build_client(std::env::var_os("CARGO_FEATURE_CLIENT").is_some())
            .build_server(std::env::var_os("CARGO_FEATURE_SERVER").is_some())
            .file_descriptor_set_path(out.join(format!("grpc_reflection_{version}.bin")))
            .compile_protos(
                &[format!("proto/grpc/reflection/{version}/reflection.proto")],
                &["proto".to_owned()],
            )?;
    }
    Ok(())
}
