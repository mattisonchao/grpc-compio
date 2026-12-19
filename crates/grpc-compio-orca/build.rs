//! Generates the ORCA messages, server and client from the vendored
//! protos, and the small echo service the integration tests serve.

fn main() -> std::io::Result<()> {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    grpc_compio_build::configure()
        .file_descriptor_set_path(out.join("xds_orca_v3.bin"))
        .compile_protos(
            &[
                "proto/xds/data/orca/v3/orca_load_report.proto",
                "proto/xds/service/orca/v3/orca.proto",
            ],
            &["proto"],
        )?;
    grpc_compio_build::configure().compile_protos(&["tests/proto/echo.proto"], &["tests/proto"])
}
