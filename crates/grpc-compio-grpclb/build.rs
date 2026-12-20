//! Generates the `grpc.lb.v1` messages, client and server from the vendored
//! proto.

fn main() -> std::io::Result<()> {
    grpc_compio_build::configure()
        .compile_protos(&["proto/grpc/lb/v1/load_balancer.proto"], &["proto"])
}
