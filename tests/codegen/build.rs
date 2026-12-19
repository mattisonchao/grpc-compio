//! Generates the code for `proto/test.proto`: the client with the `client`
//! feature, the server with the `server` feature.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = std::env::var_os("CARGO_FEATURE_CLIENT").is_some();
    let server = std::env::var_os("CARGO_FEATURE_SERVER").is_some();
    grpc_compio_build::configure()
        .build_client(client)
        .build_server(server)
        .compile_protos(&["proto/test.proto"], &["proto"])?;
    Ok(())
}
