# grpc-compio-build

Code generation for [grpc-compio](https://github.com/mattisonchao/grpc-compio):
turns `.proto` files into Rust messages (with prost), service traits and
servers, and clients, from `build.rs`, as tonic-build does for tonic. It uses
a vendored `protoc`, so nothing needs installing.

```rust,ignore
// build.rs
fn main() -> Result<(), Box<dyn std::error::Error>> {
    grpc_compio_build::compile_protos("proto/helloworld/helloworld.proto")?;
    Ok(())
}
```

`grpc_compio::include_proto!("helloworld")` then brings in the generated code.
For more control, `grpc_compio_build::configure()` returns a builder:
`.build_client(false)`, `.build_server(false)`, `.file_descriptor_set_path(..)`
for reflection, then `.compile_protos(&protos, &includes)`.

- Guide: [getting-started skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/getting-started/SKILL.md)
- API: [docs.rs/grpc-compio-build](https://docs.rs/grpc-compio-build)

License: Apache-2.0
