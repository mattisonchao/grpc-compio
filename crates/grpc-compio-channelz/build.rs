//! Generates the `grpc.channelz.v1` messages, server and client from the
//! vendored proto.

fn main() -> std::io::Result<()> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    grpc_compio_build::configure()
        .file_descriptor_set_path(out.join("grpc_channelz_v1.bin"))
        .compile_protos(&["proto/grpc/channelz/v1/channelz.proto"], &["proto"])
}
