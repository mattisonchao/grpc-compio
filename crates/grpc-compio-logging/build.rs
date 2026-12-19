//! Generates the `grpc.binarylog.v1` messages from the vendored proto.

fn main() -> std::io::Result<()> {
    grpc_compio_build::configure()
        .compile_protos(&["proto/grpc/binlog/v1/binarylog.proto"], &["proto"])
}
