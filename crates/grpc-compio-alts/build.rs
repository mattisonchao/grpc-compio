//! Generates the `grpc.gcp` messages and the `HandshakerService` client and
//! server from the vendored protos. The server is what the tests' fake
//! handshaker serves.

fn main() -> std::io::Result<()> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    grpc_compio_build::configure()
        .build_client(true)
        .build_server(true)
        .file_descriptor_set_path(out.join("grpc_gcp.bin"))
        .compile_protos(
            &[
                "proto/grpc/gcp/handshaker.proto",
                "proto/grpc/gcp/altscontext.proto",
            ],
            &["proto"],
        )
}
