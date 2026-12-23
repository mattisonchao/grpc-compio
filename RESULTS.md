# Benchmark results

Written by `benches/run.sh` on 2026-12-23 09:37 UTC, commit `ad9875b9`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V45 96-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run ended: 3.14 2.42 1.12
- Server and client on the same machine over loopback, 2 cores each:
  grpc-compio with one compio runtime and `SO_REUSEPORT` listener per slot,
  tonic 0.14 on a tokio multi-thread runtime with 2 workers.
  Each client has one channel per slot.
- 0.3 s warm-up, then 2 s measured per workload; a fresh server each time.
- Latency in µs. For server streaming, QPS counts received messages and latency is the
  time between them. Concurrency is calls (or streams) in flight over all client slots.
- Short runs on a shared machine: treat differences under ~20% as noise.

## Throughput

| RPC | Size (B) | Concurrency | grpc-compio QPS | tonic QPS | grpc-compio / tonic |
|---|--:|--:|--:|--:|--:|
| unary | 0 | 1 | 17538 | 17472 | 1.00 |
| unary | 0 | 16 | 100478 | 118059 | 0.85 |
| unary | 0 | 256 | 130240 | 141764 | 0.92 |
| unary | 1024 | 1 | 14534 | 14143 | 1.03 |
| unary | 1024 | 16 | 62322 | 83141 | 0.75 |
| unary | 1024 | 256 | 48604 | 100480 | 0.48 |
| unary | 65536 | 1 | 6362 | 5848 | 1.09 |
| unary | 65536 | 16 | 10244 | 21196 | 0.48 |
| unary | 65536 | 256 | 8614 | 20629 | 0.42 |
| server-stream | 0 | 1 | 7664440 | 10587274 | 0.72 |
| server-stream | 0 | 16 | 13841022 | 20997008 | 0.66 |
| server-stream | 0 | 256 | 13876682 | 21680173 | 0.64 |
| server-stream | 1024 | 1 | 1592564 | 1131920 | 1.41 |
| server-stream | 1024 | 16 | 1938551 | 1892513 | 1.02 |
| server-stream | 1024 | 256 | 963852 | 1761960 | 0.55 |
| server-stream | 65536 | 1 | 28400 | 24194 | 1.17 |
| server-stream | 65536 | 16 | 19824 | 40450 | 0.49 |
| server-stream | 65536 | 256 | 32495 | 36238 | 0.90 |
| ping-pong | 0 | 1 | 29282 | 26236 | 1.12 |
| ping-pong | 0 | 16 | 307952 | 226846 | 1.36 |
| ping-pong | 0 | 256 | 944896 | 619613 | 1.52 |
| ping-pong | 1024 | 1 | 28245 | 26793 | 1.05 |
| ping-pong | 1024 | 16 | 96436 | 193598 | 0.50 |
| ping-pong | 1024 | 256 | 80330 | 206136 | 0.39 |
| ping-pong | 65536 | 1 | 6272 | 9226 | 0.68 |
| ping-pong | 65536 | 16 | 8920 | 29607 | 0.30 |
| ping-pong | 65536 | 256 | 14200 | 25105 | 0.57 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 17538 | 51.8 | 97.7 | 772.6 | 0 | 11 |  |
| unary | 0 | 1 | tonic | 17472 | 50.8 | 196.2 | 865.3 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 100478 | 157.3 | 306.4 | 1894.4 | 0 | 11 |  |
| unary | 0 | 16 | tonic | 118059 | 129.7 | 270.3 | 683.5 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 130240 | 1856.5 | 3983.4 | 5074.9 | 0 | 13 |  |
| unary | 0 | 256 | tonic | 141764 | 1732.6 | 3557.4 | 6209.5 | 0 | 7 |  |
| unary | 1024 | 1 | grpc-compio | 14534 | 65.4 | 117.6 | 1660.9 | 0 | 10 |  |
| unary | 1024 | 1 | tonic | 14143 | 65.9 | 118.3 | 1443.8 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 62322 | 238.3 | 415.7 | 1404.9 | 0 | 11 |  |
| unary | 1024 | 16 | tonic | 83141 | 192.1 | 298.0 | 453.9 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 48604 | 5242.9 | 9470.0 | 14581.8 | 0 | 14 |  |
| unary | 1024 | 256 | tonic | 100480 | 2453.5 | 5333.0 | 7888.9 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 6362 | 145.2 | 204.7 | 1022.5 | 0 | 11 |  |
| unary | 65536 | 1 | tonic | 5848 | 154.5 | 359.4 | 1623.0 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 10244 | 1520.6 | 3270.7 | 6840.3 | 0 | 12 |  |
| unary | 65536 | 16 | tonic | 21196 | 717.8 | 1651.7 | 3037.2 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 8614 | 28983.3 | 47251.5 | 48988.2 | 0 | 31 |  |
| unary | 65536 | 256 | tonic | 20629 | 11894.8 | 20086.8 | 24887.3 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 7664440 | 0.1 | 0.1 | 0.2 | 0 | 11 |  |
| server-stream | 0 | 1 | tonic | 10587274 | 0.1 | 0.1 | 0.1 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 13841022 | 0.1 | 0.1 | 0.2 | 0 | 23 |  |
| server-stream | 0 | 16 | tonic | 20997008 | 0.1 | 0.1 | 0.1 | 0 | 13 |  |
| server-stream | 0 | 256 | grpc-compio | 13876682 | 0.1 | 0.1 | 0.2 | 0 | 79 |  |
| server-stream | 0 | 256 | tonic | 21680173 | 0.1 | 0.1 | 0.1 | 0 | 43 |  |
| server-stream | 1024 | 1 | grpc-compio | 1592564 | 0.2 | 9.2 | 14.1 | 0 | 11 |  |
| server-stream | 1024 | 1 | tonic | 1131920 | 0.1 | 19.4 | 50.4 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1938551 | 0.2 | 142.3 | 253.6 | 0 | 23 |  |
| server-stream | 1024 | 16 | tonic | 1892513 | 0.1 | 105.5 | 557.1 | 0 | 22 |  |
| server-stream | 1024 | 256 | grpc-compio | 963852 | 0.2 | 5931.0 | 7655.4 | 0 | 82 |  |
| server-stream | 1024 | 256 | tonic | 1761960 | 0.1 | 1920.0 | 4218.9 | 0 | 61 |  |
| server-stream | 65536 | 1 | grpc-compio | 28400 | 30.2 | 77.0 | 119.7 | 0 | 10 |  |
| server-stream | 65536 | 1 | tonic | 24194 | 36.6 | 120.3 | 237.4 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 19824 | 751.6 | 1053.7 | 1264.6 | 0 | 22 |  |
| server-stream | 65536 | 16 | tonic | 40450 | 263.4 | 2498.6 | 4472.8 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 32495 | 7876.6 | 12476.4 | 15253.5 | 0 | 103 |  |
| server-stream | 65536 | 256 | tonic | 36238 | 6860.8 | 11927.6 | 14352.4 | 0 | 83 |  |
| ping-pong | 0 | 1 | grpc-compio | 29282 | 33.6 | 48.2 | 60.4 | 0 | 11 |  |
| ping-pong | 0 | 1 | tonic | 26236 | 35.6 | 57.3 | 371.7 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 307952 | 49.0 | 75.0 | 101.2 | 0 | 10 |  |
| ping-pong | 0 | 16 | tonic | 226846 | 70.9 | 114.9 | 179.1 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 944896 | 262.9 | 361.5 | 449.8 | 0 | 16 |  |
| ping-pong | 0 | 256 | tonic | 619613 | 395.3 | 857.6 | 1328.1 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 28245 | 34.4 | 50.7 | 79.4 | 0 | 10 |  |
| ping-pong | 1024 | 1 | tonic | 26793 | 36.6 | 50.9 | 75.0 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 96436 | 163.8 | 216.7 | 246.1 | 0 | 10 |  |
| ping-pong | 1024 | 16 | tonic | 193598 | 85.6 | 136.6 | 234.9 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 80330 | 3035.1 | 4235.3 | 10461.2 | 0 | 16 |  |
| ping-pong | 1024 | 256 | tonic | 206136 | 1208.3 | 1957.9 | 3704.8 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 6272 | 142.7 | 458.2 | 808.4 | 0 | 10 |  |
| ping-pong | 65536 | 1 | tonic | 9226 | 105.9 | 149.4 | 544.3 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 8920 | 1675.3 | 4571.1 | 5316.6 | 0 | 13 |  |
| ping-pong | 65536 | 16 | tonic | 29607 | 536.6 | 1069.1 | 1860.6 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 14200 | 18120.7 | 19513.3 | 21692.4 | 0 | 46 |  |
| ping-pong | 65536 | 256 | tonic | 25105 | 9764.9 | 15851.5 | 19087.4 | 0 | 57 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-23 09:42 UTC, commit `ad9875b9`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.33 5.33 2.63.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 20035 | 46 / 74 | 10933 | 88 / 128 | 1.83 | 3 of 3 |
| unary_qps | 226563 | 1061 / 2811 | 81542 | 2939 / 7389 | 2.85 | 3 of 3 |
| streaming_ping_pong | 30349 | 32 / 46 | 13422 | 73 / 97 | 2.27 | 3 of 3 |
| streaming_qps | 944569 | 265 / 627 | 141722 | 1720 / 3900 | 6.62 | 3 of 3 |
| unary_qps_1KiB | 111657 | 2203 / 5588 | 74443 | 3249 / 8021 | 1.50 | 3 of 3 |
| streaming_qps_64KiB | 21627 | 695 / 1373 | 30513 | 485 / 1246 | 0.72 | 0 of 3 |
<!-- qps:end -->
