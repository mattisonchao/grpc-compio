# grpc-compio-logging

Call logging for [grpc-compio](https://github.com/mattisonchao/grpc-compio):
binary logs as gRFC
[A16](https://github.com/grpc/proposal/blob/master/A16-binary-logging.md)
defines them (`grpc.binarylog.v1` entries, chosen by the
`GRPC_BINARY_LOG_FILTER` syntax), and structured per-call logs with rules per
method and event, as gRPC observability logging has them.

```rust,ignore
use grpc_compio_logging::binarylog::{BinaryLog, FileSink, Filter};

let sink = FileSink::create("/var/log/grpc.binlog")?; // clones share the file across cores
let filter = Filter::from_env()?.unwrap_or_default(); // GRPC_BINARY_LOG_FILTER

// On each core:
let log = BinaryLog::new(filter, sink.clone());
let server = Server::builder().observer(log.clone()); // the server's calls
let channel = channel.observer(log.clone());           // a client's calls
let client = GreeterClient::new(channel);
```

Structured call logs work the same way with `calllog::CallLog`, configured with
`calllog::Config` (or `Config::from_json`) and any `Fn(LogEntry)` as the sink.

- Guide: [observability skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/observability/SKILL.md)
- API: [docs.rs/grpc-compio-logging](https://docs.rs/grpc-compio-logging)

License: Apache-2.0
