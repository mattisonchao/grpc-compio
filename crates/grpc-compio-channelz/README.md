# grpc-compio-channelz

The [gRPC channelz service](https://github.com/grpc/proposal/blob/master/A14-channelz.md)
(`grpc.channelz.v1.Channelz`) for [grpc-compio](https://github.com/mattisonchao/grpc-compio),
and the admin services in one call. It reports the servers, channels,
subchannels and sockets of a process, with their call, stream and message
counts, to tools such as `grpcdebug`.

```rust,ignore
use grpc_compio::channelz::Channelz;
use grpc_compio_channelz::admin::add_admin_services;

let channelz = Channelz::new(); // Send + Sync: share it with every slot

// On each slot:
add_admin_services(Server::builder().listen(addr), &channelz)
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve()
    .await?;

// Report a client channel, its subchannels and connections too:
let channel = endpoint.channelz(&channelz).connect_lazy();
```

- Guide: [observability skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/observability/SKILL.md)
- API: [docs.rs/grpc-compio-channelz](https://docs.rs/grpc-compio-channelz)

License: Apache-2.0
