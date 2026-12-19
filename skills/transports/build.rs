//! Generates the helloworld server and client, from the getting-started
//! skill's proto.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("../getting-started/proto/helloworld/helloworld.proto")?;
    Ok(())
}
