//! Generates the benchmark service for each framework.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/bench.proto")?;
    Ok(())
}
