//! Generates the benchmark service for each framework.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/bench.proto")?;
    // gRPC's benchmark services, for the worker C++'s qps driver runs.
    grpc_compio_build::configure().compile_protos(
        &[
            "../interop/proto/grpc/testing/benchmark_service.proto",
            "../interop/proto/grpc/testing/worker_service.proto",
        ],
        &["../interop/proto"],
    )?;
    #[cfg(feature = "tonic")]
    {
        // tonic's code goes in a directory of its own: both generators
        // name their file after the proto package.
        let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("tonic");
        std::fs::create_dir_all(&out)?;
        // SAFETY: build scripts are single-threaded.
        #[allow(unsafe_code)]
        unsafe {
            std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
        }
        tonic_prost_build::configure()
            .out_dir(&out)
            .compile_protos(&["proto/bench.proto"], &["proto"])?;
    }
    Ok(())
}
