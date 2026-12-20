//! Generates the code for `proto/test.proto`: the client with the `client`
//! feature, the server with the `server` feature. With `server`, also a
//! server with default method stubs, under `stubs/` in the output
//! directory.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = std::env::var_os("CARGO_FEATURE_CLIENT").is_some();
    let server = std::env::var_os("CARGO_FEATURE_SERVER").is_some();
    grpc_compio_build::configure()
        .build_client(client)
        .build_server(server)
        .compile_protos(&["proto/test.proto"], &["proto"])?;
    if server {
        let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("stubs");
        std::fs::create_dir_all(&out_dir)?;
        grpc_compio_build::configure()
            .out_dir(out_dir)
            .build_client(false)
            .build_server(true)
            .generate_default_stubs(true)
            .compile_protos(&["proto/test.proto"], &["proto"])?;
    }
    Ok(())
}
