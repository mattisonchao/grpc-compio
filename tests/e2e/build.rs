//! Generates the e2e service's server and client.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/e2e.proto")?;
    Ok(())
}
