//! Generates the interop test services from the vendored protos in
//! `../proto`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::configure()
        .build_server(true)
        .build_client(true)
        .generate_default_stubs(true)
        .compile_protos(&["../proto/grpc/testing/test.proto"], &["../proto"])?;
    Ok(())
}
