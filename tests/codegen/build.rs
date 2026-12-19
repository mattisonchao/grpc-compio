//! Generates the code for `proto/test.proto`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::configure()
        .build_server(true)
        .compile_protos(&["proto/test.proto"], &["proto"])?;
    Ok(())
}
