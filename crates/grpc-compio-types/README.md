# grpc-compio-types

Typed gRPC rich error details for [grpc-compio](https://github.com/mattisonchao/grpc-compio):
the standard `google.rpc` error details (`BadRequest`, `RetryInfo`,
`ErrorInfo`, `QuotaFailure`, ...) carried in a status's
`grpc-status-details-bin` as an encoded `google.rpc.Status`, so gRPC C++,
grpc-go, grpc-java and tonic read them too. The API follows tonic-types.

```rust,ignore
use grpc_compio::{Code, Status};
use grpc_compio_types::{ErrorDetails, StatusExt};

// Server: fail a call with details.
let details = ErrorDetails::with_bad_request_violation("email", "not an address");
return Err(Status::with_error_details(Code::InvalidArgument, "invalid request", details));

// Client: read them back.
if let Some(bad_request) = status.error_details().bad_request() {
    for violation in &bad_request.field_violations {
        eprintln!("{}: {}", violation.field, violation.description);
    }
}
```

- Guide: [errors-and-metadata skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/errors-and-metadata/SKILL.md)
- API: [docs.rs/grpc-compio-types](https://docs.rs/grpc-compio-types)

License: Apache-2.0
