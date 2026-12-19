//! Generates the servers and clients of the example protos.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/helloworld/helloworld.proto")?;
    grpc_compio_build::compile_protos("proto/routeguide/route_guide.proto")?;
    Ok(())
}
