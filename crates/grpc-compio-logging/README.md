# grpc-compio-logging

Call logging for [grpc-compio](https://github.com/mattisonchao/grpc-compio),
as [`tracing`](https://docs.rs/tracing) events: binary logs as gRFC
[A16](https://github.com/grpc/proposal/blob/master/A16-binary-logging.md)
defines them (`grpc.binarylog.v1` entries, chosen by the
`GRPC_BINARY_LOG_FILTER` syntax), and structured per-call logs with rules per
method and event, as gRPC observability logging has them.

```rust,ignore
use grpc_compio_logging::binarylog::{BinaryLog, Filter};

let filter = Filter::from_env()?.unwrap_or_default(); // GRPC_BINARY_LOG_FILTER

// On each core:
let log = BinaryLog::new(filter);
let server = Server::builder().observer(log.clone()); // the server's calls
let channel = channel.observer(log.clone());           // a client's calls
let client = GreeterClient::new(channel);
```

Structured call logs work the same way with `calllog::CallLog`, configured with
`calllog::Config` (or `Config::from_json`). Entries are `INFO` events under the
`grpc_compio::binarylog` and `grpc_compio::calllog` targets, inside each
call's span: send them to the console, JSON lines, rolling files
(`tracing-appender`) or OpenTelemetry logs (`opentelemetry-appender-tracing`)
with your subscriber.

- Guide and recipes: [observability skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/observability/SKILL.md)
- API: [docs.rs/grpc-compio-logging](https://docs.rs/grpc-compio-logging)

License: Apache-2.0
