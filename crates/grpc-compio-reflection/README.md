# grpc-compio-reflection

The [gRPC server reflection service](https://github.com/grpc/grpc/blob/master/doc/server-reflection.md)
(`grpc.reflection.v1` and `grpc.reflection.v1alpha`) for
[grpc-compio](https://github.com/mattisonchao/grpc-compio), so tools such as
grpcurl can discover a server's services.

```rust,ignore
let reflection = grpc_compio_reflection::server::Builder::configure()
    .register_encoded_file_descriptor_set(MY_FILE_DESCRIPTOR_SET)
    .build()?; // Send + Sync: build once

// On each slot:
Server::builder()
    .listen(addr)
    .add_service(reflection.v1())
    .add_service(reflection.v1alpha())
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve()
    .await?;
```

- Guide: [health-and-reflection skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/health-and-reflection/SKILL.md)
- API: [docs.rs/grpc-compio-reflection](https://docs.rs/grpc-compio-reflection)

License: Apache-2.0
