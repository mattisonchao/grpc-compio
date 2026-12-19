//! Generates the benchmark service for each framework.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/bench.proto")?;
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
