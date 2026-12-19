# grpc-compio-channelz

The [gRPC channelz service](https://github.com/grpc/proposal/blob/master/A14-channelz.md)
(`grpc.channelz.v1.Channelz`) for [grpc-compio](https://github.com/mattisonchao/grpc-compio),
and the admin services in one call. It reports the servers, channels,
subchannels and sockets of a process, with their call, stream and message
counts, to tools such as `grpcdebug`.

```rust,ignore
use grpc_compio::channelz::Channelz;
use grpc_compio_channelz::admin::add_admin_services;

let channelz = Channelz::new(); // Send + Sync: share it with every core

// On each core:
add_admin_services(Server::builder(), &channelz)
    .add_service(GreeterServer::new(MyGreeter::default()))
    .serve(addr)
    .await?;

// Count a client channel's calls too:
let channel = channelz.track("http://[::1]:50051", endpoint.connect_lazy());
```
