//! Generates the `google.rpc` messages (`Status` and the standard error
//! details) from the vendored protos, with `prost::Name` so each knows its
//! type URL.

fn main() -> std::io::Result<()> {
    let mut config = prost_build::Config::new();
    config
        .enable_type_names()
        .type_name_domain(["."], "type.googleapis.com")
        // Their comments hold JSON and proto examples that rustdoc would
        // run as doctests.
        .disable_comments([
            ".google.rpc.ErrorInfo",
            ".google.rpc.BadRequest.FieldViolation.field",
        ]);
    grpc_compio_build::configure()
        .build_client(false)
        .build_server(false)
        .compile_with_config(
            config,
            &[
                "proto/google/rpc/status.proto",
                "proto/google/rpc/error_details.proto",
            ],
            &["proto"],
        )
}
