//! Generates the `lb.Who` server and client.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/lb/lb.proto")?;
    Ok(())
}
