//! Generates the code for `proto/test.proto`: the client with the `client`
//! feature, the server with the `server` feature. With `server`, also a
//! server with default method stubs, under `stubs/` in the output
//! directory, and one whose methods take `self: Rc<Self>`, under `rcself/`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = std::env::var_os("CARGO_FEATURE_CLIENT").is_some();
    let server = std::env::var_os("CARGO_FEATURE_SERVER").is_some();
    grpc_compio_build::configure()
        .build_client(client)
        .build_server(server)
        .compile_protos(&["proto/test.proto"], &["proto"])?;
    if server {
        let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
        for (dir, rc_self) in [("stubs", false), ("rcself", true)] {
            let out_dir = out.join(dir);
            std::fs::create_dir_all(&out_dir)?;
            grpc_compio_build::configure()
                .out_dir(out_dir)
                .build_client(false)
                .build_server(true)
                .generate_default_stubs(true)
                .use_rc_self(rc_self)
                .compile_protos(&["proto/test.proto"], &["proto"])?;
        }
    }
    Ok(())
}
