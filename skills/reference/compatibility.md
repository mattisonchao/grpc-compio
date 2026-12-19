# Compatibility

grpc-compio speaks the standard gRPC protocol, so its clients and servers work with every other gRPC implementation. Every release runs gRPC's interop test cases in both directions against gRPC C++, grpc-go, tonic and grpc-rust:

- unary, client, server and bidirectional streaming, empty streams and large messages,
- custom metadata, status codes and messages, unimplemented methods and services,
- cancellation, deadlines and timeouts,
- compressed requests and responses,
- per-call credentials and connection scaling.

HTTP/3 follows gRFC G2; most other gRPC implementations don't speak it yet, so connections to them use HTTP/2.

