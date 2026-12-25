# Benchmark results

Written by `benches/run.sh` on 2026-12-25 09:34 UTC, commit `d3ecbaca`.

- CPUs: 4 (AuthenticAMD AMD EPYC 7763 64-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.53 2.40 1.07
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
| unary | 0 | 1 | 6408 | 7161 | 0.89 |
| unary | 0 | 16 | 50584 | 51511 | 0.98 |
| unary | 0 | 256 | 75972 | 75688 | 1.00 |
| unary | 1024 | 1 | 5530 | 6282 | 0.88 |
| unary | 1024 | 16 | 24776 | 33592 | 0.74 |
| unary | 1024 | 256 | 24214 | 52444 | 0.46 |
| unary | 65536 | 1 | 2593 | 3234 | 0.80 |
| unary | 65536 | 16 | 5736 | 9440 | 0.61 |
| unary | 65536 | 256 | 7134 | 13558 | 0.53 |
| server-stream | 0 | 1 | 5220484 | 7851492 | 0.66 |
| server-stream | 0 | 16 | 9224742 | 14979730 | 0.62 |
| server-stream | 0 | 256 | 7555232 | 14969785 | 0.50 |
| server-stream | 1024 | 1 | 834542 | 778624 | 1.07 |
| server-stream | 1024 | 16 | 1075550 | 1293848 | 0.83 |
| server-stream | 1024 | 256 | 631148 | 1325628 | 0.48 |
| server-stream | 65536 | 1 | 17968 | 15288 | 1.18 |
| server-stream | 65536 | 16 | 11484 | 26908 | 0.43 |
| server-stream | 65536 | 256 | 12432 | 25559 | 0.49 |
| ping-pong | 0 | 1 | 12568 | 13327 | 0.94 |
| ping-pong | 0 | 16 | 128922 | 125371 | 1.03 |
| ping-pong | 0 | 256 | 467491 | 363852 | 1.28 |
| ping-pong | 1024 | 1 | 13086 | 12594 | 1.04 |
| ping-pong | 1024 | 16 | 51956 | 106196 | 0.49 |
| ping-pong | 1024 | 256 | 59207 | 126837 | 0.47 |
| ping-pong | 65536 | 1 | 4276 | 5298 | 0.81 |
| ping-pong | 65536 | 16 | 6452 | 16054 | 0.40 |
| ping-pong | 65536 | 256 | 6400 | 16153 | 0.40 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 6408 | 142.5 | 208.8 | 219.9 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 7161 | 138.1 | 172.9 | 196.2 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 50584 | 303.4 | 460.8 | 536.1 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 51511 | 302.6 | 522.2 | 737.3 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 75972 | 3364.9 | 3627.0 | 4087.8 | 0 | 16 |  |
| unary | 0 | 256 | tonic | 75688 | 3334.1 | 5599.2 | 6623.2 | 0 | 7 |  |
| unary | 1024 | 1 | grpc-compio | 5530 | 172.5 | 231.8 | 258.9 | 0 | 12 |  |
| unary | 1024 | 1 | tonic | 6282 | 157.4 | 194.2 | 215.4 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 24776 | 649.7 | 750.1 | 1430.5 | 0 | 14 |  |
| unary | 1024 | 16 | tonic | 33592 | 463.1 | 925.2 | 1401.9 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 24214 | 12107.8 | 13230.1 | 14680.1 | 0 | 17 |  |
| unary | 1024 | 256 | tonic | 52444 | 4730.9 | 8831.0 | 10731.5 | 0 | 9 |  |
| unary | 65536 | 1 | grpc-compio | 2593 | 412.9 | 472.6 | 510.2 | 0 | 12 |  |
| unary | 65536 | 1 | tonic | 3234 | 300.0 | 385.0 | 425.7 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 5736 | 2551.8 | 3719.2 | 4685.8 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 9440 | 1612.8 | 4028.4 | 6647.8 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 7134 | 30883.8 | 49152.0 | 50036.7 | 0 | 33 |  |
| unary | 65536 | 256 | tonic | 13558 | 17956.9 | 29540.4 | 33226.8 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 5220484 | 0.1 | 0.2 | 0.3 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 7851492 | 0.1 | 0.1 | 0.3 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 9224742 | 0.1 | 0.2 | 0.3 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 14979730 | 0.1 | 0.1 | 0.2 | 0 | 15 |  |
| server-stream | 0 | 256 | grpc-compio | 7555232 | 0.1 | 0.2 | 0.3 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 14969785 | 0.1 | 0.1 | 0.2 | 0 | 41 |  |
| server-stream | 1024 | 1 | grpc-compio | 834542 | 0.3 | 21.5 | 36.3 | 0 | 14 |  |
| server-stream | 1024 | 1 | tonic | 778624 | 0.1 | 29.8 | 86.5 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1075550 | 0.4 | 260.6 | 357.4 | 0 | 26 |  |
| server-stream | 1024 | 16 | tonic | 1293848 | 0.2 | 172.3 | 773.6 | 0 | 22 |  |
| server-stream | 1024 | 256 | grpc-compio | 631148 | 0.4 | 7667.7 | 13721.6 | 0 | 86 |  |
| server-stream | 1024 | 256 | tonic | 1325628 | 0.2 | 2488.3 | 5009.4 | 0 | 60 |  |
| server-stream | 65536 | 1 | grpc-compio | 17968 | 48.7 | 117.6 | 143.6 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 15288 | 56.1 | 274.9 | 525.3 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 11484 | 1082.4 | 2244.6 | 3221.5 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 26908 | 405.8 | 3489.8 | 4497.4 | 0 | 18 |  |
| server-stream | 65536 | 256 | grpc-compio | 12432 | 18120.7 | 36962.3 | 42893.3 | 0 | 104 |  |
| server-stream | 65536 | 256 | tonic | 25559 | 9781.2 | 16564.2 | 19775.5 | 0 | 80 |  |
| ping-pong | 0 | 1 | grpc-compio | 12568 | 67.9 | 121.9 | 129.3 | 0 | 13 |  |
| ping-pong | 0 | 1 | tonic | 13327 | 71.7 | 101.4 | 113.1 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 128922 | 118.8 | 191.1 | 714.2 | 0 | 13 |  |
| ping-pong | 0 | 16 | tonic | 125371 | 128.0 | 219.3 | 375.0 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 467491 | 548.4 | 614.4 | 1039.4 | 0 | 17 |  |
| ping-pong | 0 | 256 | tonic | 363852 | 668.7 | 1581.1 | 2271.2 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 13086 | 69.5 | 118.9 | 133.1 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 12594 | 76.7 | 106.6 | 124.0 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 51956 | 256.3 | 601.1 | 629.8 | 0 | 14 |  |
| ping-pong | 1024 | 16 | tonic | 106196 | 155.1 | 258.8 | 501.2 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 59207 | 4288.5 | 5058.6 | 5824.5 | 0 | 18 |  |
| ping-pong | 1024 | 256 | tonic | 126837 | 1996.8 | 3045.4 | 3618.8 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 4276 | 207.7 | 363.5 | 392.2 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 5298 | 187.5 | 246.8 | 268.8 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 6452 | 2306.0 | 3512.3 | 3735.6 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 16054 | 996.4 | 1757.2 | 2267.1 | 0 | 7 |  |
| ping-pong | 65536 | 256 | grpc-compio | 6400 | 36864.0 | 52199.4 | 52428.8 | 0 | 50 |  |
| ping-pong | 65536 | 256 | tonic | 16153 | 14966.8 | 25018.4 | 29163.5 | 0 | 60 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-25 09:39 UTC, commit `d3ecbaca`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 7.90 5.35 2.62.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 6033 | 180 / 212 | 4487 | 218 / 260 | 1.34 | 3 of 3 |
| unary_qps | 100071 | 2503 / 5473 | 34358 | 7016 / 16998 | 2.74 | 3 of 3 |
| streaming_ping_pong | 13157 | 65 / 120 | 6409 | 153 / 192 | 2.06 | 3 of 3 |
| streaming_qps | 449861 | 508 / 1257 | 74432 | 3263 / 7404 | 6.09 | 3 of 3 |
| unary_qps_1KiB | 48920 | 5004 / 11388 | 33204 | 7371 / 16287 | 1.47 | 3 of 3 |
| streaming_qps_64KiB | 10872 | 1360 / 2593 | 16441 | 931 / 1892 | 0.68 | 0 of 3 |
<!-- qps:end -->
