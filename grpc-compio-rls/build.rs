//! Generates the `grpc.lookup.v1` messages, client and server from the
//! vendored protos.

fn main() -> std::io::Result<()> {
    grpc_compio_build::configure().compile_protos(
        &[
            "proto/grpc/lookup/v1/rls.proto",
            "proto/grpc/lookup/v1/rls_config.proto",
        ],
        &["proto"],
    )
}
