# Benchmark results

Written by `benches/run.sh` on 2026-12-28 11:05 UTC, commit `15e92182`.

- CPUs: 4 (GenuineIntel INTEL(R) XEON(R) PLATINUM 8573C), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 2.88 2.94 1.87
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
| unary | 0 | 1 | 13109 | 11607 | 1.13 |
| unary | 0 | 16 | 62710 | 54492 | 1.15 |
| unary | 0 | 256 | 85248 | 99398 | 0.86 |
| unary | 1024 | 1 | 12194 | 10898 | 1.12 |
| unary | 1024 | 16 | 41434 | 65926 | 0.63 |
| unary | 1024 | 256 | 38224 | 76421 | 0.50 |
| unary | 65536 | 1 | 4963 | 4824 | 1.03 |
| unary | 65536 | 16 | 13048 | 13280 | 0.98 |
| unary | 65536 | 256 | 9512 | 16147 | 0.59 |
| server-stream | 0 | 1 | 6298148 | 8548210 | 0.74 |
| server-stream | 0 | 16 | 10490490 | 17822360 | 0.59 |
| server-stream | 0 | 256 | 10980004 | 17867316 | 0.61 |
| server-stream | 1024 | 1 | 1281488 | 1336152 | 0.96 |
| server-stream | 1024 | 16 | 1904036 | 2011428 | 0.95 |
| server-stream | 1024 | 256 | 1776138 | 1946001 | 0.91 |
| server-stream | 65536 | 1 | 28814 | 27216 | 1.06 |
| server-stream | 65536 | 16 | 33216 | 38764 | 0.86 |
| server-stream | 65536 | 256 | 30828 | 34718 | 0.89 |
| ping-pong | 0 | 1 | 21050 | 19046 | 1.11 |
| ping-pong | 0 | 16 | 198332 | 202127 | 0.98 |
| ping-pong | 0 | 256 | 593408 | 433993 | 1.37 |
| ping-pong | 1024 | 1 | 20931 | 18136 | 1.15 |
| ping-pong | 1024 | 16 | 125963 | 177794 | 0.71 |
| ping-pong | 1024 | 256 | 75860 | 208244 | 0.36 |
| ping-pong | 65536 | 1 | 6054 | 7817 | 0.77 |
| ping-pong | 65536 | 16 | 8444 | 24178 | 0.35 |
| ping-pong | 65536 | 256 | 13376 | 20650 | 0.65 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 13109 | 71.3 | 115.1 | 175.0 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 11607 | 83.6 | 121.5 | 152.4 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 62710 | 247.3 | 493.8 | 692.7 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 54492 | 295.7 | 457.0 | 519.9 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 85248 | 3002.4 | 3115.0 | 3188.7 | 0 | 15 |  |
| unary | 0 | 256 | tonic | 99398 | 2426.9 | 5201.9 | 6225.9 | 0 | 7 |  |
| unary | 1024 | 1 | grpc-compio | 12194 | 78.0 | 122.7 | 171.5 | 0 | 13 |  |
| unary | 1024 | 1 | tonic | 10898 | 89.1 | 131.7 | 170.8 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 41434 | 366.8 | 641.5 | 724.0 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 65926 | 229.0 | 449.5 | 628.2 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 38224 | 7176.2 | 7876.6 | 8421.4 | 0 | 16 |  |
| unary | 1024 | 256 | tonic | 76421 | 3141.6 | 7462.9 | 9797.6 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 4963 | 184.2 | 274.9 | 356.4 | 0 | 12 |  |
| unary | 65536 | 1 | tonic | 4824 | 197.8 | 268.5 | 361.2 | 0 | 5 |  |
| unary | 65536 | 16 | grpc-compio | 13048 | 1218.6 | 1579.0 | 2023.4 | 0 | 16 |  |
| unary | 65536 | 16 | tonic | 13280 | 1221.6 | 1835.0 | 2170.9 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 9512 | 25362.4 | 32473.1 | 32735.2 | 0 | 35 |  |
| unary | 65536 | 256 | tonic | 16147 | 15253.5 | 24608.8 | 28147.7 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6298148 | 0.1 | 0.1 | 0.2 | 0 | 12 |  |
| server-stream | 0 | 1 | tonic | 8548210 | 0.1 | 0.1 | 1.7 | 0 | 5 |  |
| server-stream | 0 | 16 | grpc-compio | 10490490 | 0.2 | 0.2 | 0.3 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 17822360 | 0.1 | 0.1 | 0.1 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | 10980004 | 0.1 | 0.2 | 0.3 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 17867316 | 0.1 | 0.1 | 0.1 | 0 | 41 |  |
| server-stream | 1024 | 1 | grpc-compio | 1281488 | 0.2 | 10.1 | 25.4 | 0 | 12 |  |
| server-stream | 1024 | 1 | tonic | 1336152 | 0.2 | 19.7 | 62.7 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1904036 | 0.3 | 129.0 | 181.6 | 0 | 25 |  |
| server-stream | 1024 | 16 | tonic | 2011428 | 0.2 | 210.8 | 748.0 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 1776138 | 0.3 | 3102.7 | 5726.2 | 0 | 90 |  |
| server-stream | 1024 | 256 | tonic | 1946001 | 0.2 | 2275.3 | 4702.2 | 0 | 59 |  |
| server-stream | 65536 | 1 | grpc-compio | 28814 | 28.5 | 84.9 | 99.1 | 0 | 12 |  |
| server-stream | 65536 | 1 | tonic | 27216 | 29.2 | 203.3 | 396.3 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 33216 | 472.8 | 666.1 | 817.7 | 0 | 23 |  |
| server-stream | 65536 | 16 | tonic | 38764 | 256.1 | 2480.1 | 3362.8 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 30828 | 8282.1 | 10502.1 | 11534.3 | 0 | 104 |  |
| server-stream | 65536 | 256 | tonic | 34718 | 7254.0 | 12787.7 | 15048.7 | 0 | 75 |  |
| ping-pong | 0 | 1 | grpc-compio | 21050 | 45.0 | 74.6 | 99.6 | 0 | 12 |  |
| ping-pong | 0 | 1 | tonic | 19046 | 49.6 | 77.1 | 92.9 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 198332 | 81.6 | 113.2 | 137.0 | 0 | 13 |  |
| ping-pong | 0 | 16 | tonic | 202127 | 79.0 | 140.5 | 223.6 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 593408 | 403.7 | 551.9 | 687.1 | 0 | 17 |  |
| ping-pong | 0 | 256 | tonic | 433993 | 555.0 | 1115.1 | 1502.2 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 20931 | 45.6 | 72.6 | 91.9 | 0 | 13 |  |
| ping-pong | 1024 | 1 | tonic | 18136 | 52.8 | 81.5 | 95.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 125963 | 126.8 | 176.4 | 293.1 | 0 | 14 |  |
| ping-pong | 1024 | 16 | tonic | 177794 | 91.8 | 150.0 | 203.6 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 75860 | 3375.1 | 3680.3 | 4345.9 | 0 | 18 |  |
| ping-pong | 1024 | 256 | tonic | 208244 | 1209.3 | 1878.0 | 3067.9 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 6054 | 156.7 | 199.0 | 243.3 | 0 | 12 |  |
| ping-pong | 65536 | 1 | tonic | 7817 | 125.6 | 167.7 | 195.5 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 8444 | 1912.8 | 2170.9 | 2820.1 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 24178 | 670.2 | 1111.0 | 1554.4 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 13376 | 20004.9 | 23167.0 | 23396.4 | 0 | 49 |  |
| ping-pong | 65536 | 256 | tonic | 20650 | 11788.3 | 19431.4 | 22462.5 | 0 | 62 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-28 11:09 UTC, commit `15e92182`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.38 5.56 3.20.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 13300 | 70 / 116 | 6398 | 153 / 208 | 2.05 | 3 of 3 |
| unary_qps | 138492 | 1703 / 4310 | 58743 | 4126 / 9903 | 2.36 | 3 of 3 |
| streaming_ping_pong | 21245 | 45 / 73 | 7990 | 123 / 166 | 2.66 | 3 of 3 |
| streaming_qps | 643623 | 383 / 889 | 111070 | 2200 / 5035 | 5.79 | 3 of 3 |
| unary_qps_1KiB | 79186 | 3108 / 7071 | 54868 | 4431 / 10307 | 1.44 | 3 of 3 |
| streaming_qps_64KiB | 17358 | 864 / 1713 | 20381 | 749 / 1538 | 0.85 | 0 of 3 |
<!-- qps:end -->
