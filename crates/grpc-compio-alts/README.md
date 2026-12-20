# grpc-compio-alts

ALTS (Application Layer Transport Security) for
[grpc-compio](https://github.com/mattisonchao/grpc-compio): the transport
security Google Cloud uses between its workloads, as gRPC implements it.

- `AltsClient` secures a channel's connections:
  `Endpoint::handshaker_with(move || alts.clone())`.
- `AltsServer` secures a server's: `Server::handshaker_with(AltsServer::new)`.
- Handlers read the peer's service account from
  `AltsContext::from_request(&request)`.

Each side runs its handshake through the ALTS handshaker service (on Google
Cloud, the metadata server), then AES-128-GCM record frames protect the
connection. Off Google Cloud, name a handshaker service with
`handshaker_service_address`, as in gRPC C++.

## License

Apache-2.0
