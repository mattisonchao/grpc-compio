//! Generates the interop services from the vendored protos in `../proto`,
//! and their descriptor set, which the server's reflection serves.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    grpc_compio_build::configure()
        .build_server(true)
        .build_client(true)
        .file_descriptor_set_path(out.join("grpc_testing.bin"))
        .compile_protos(&["../proto/grpc/testing/test.proto"], &["../proto"])?;
    Ok(())
}
