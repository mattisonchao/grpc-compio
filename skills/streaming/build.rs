//! Generates the routeguide server and client.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/routeguide/route_guide.proto")?;
    Ok(())
}
