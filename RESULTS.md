# Benchmark results

Written by `benches/run.sh` on 2026-12-29 10:04 UTC, commit `a7283b76`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V45 96-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.11 2.29 1.04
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
| unary | 0 | 1 | 22864 | 21048 | 1.09 |
| unary | 0 | 16 | 120342 | 130203 | 0.92 |
| unary | 0 | 256 | 141752 | 167814 | 0.84 |
| unary | 1024 | 1 | 21020 | 16292 | 1.29 |
| unary | 1024 | 16 | 69346 | 91810 | 0.76 |
| unary | 1024 | 256 | 112590 | 113832 | 0.99 |
| unary | 65536 | 1 | 7162 | 7008 | 1.02 |
| unary | 65536 | 16 | 11136 | 23878 | 0.47 |
| unary | 65536 | 256 | 11489 | 24370 | 0.47 |
| server-stream | 0 | 1 | 8201206 | 11539359 | 0.71 |
| server-stream | 0 | 16 | 15307396 | 22759632 | 0.67 |
| server-stream | 0 | 256 | 13423157 | 23292458 | 0.58 |
| server-stream | 1024 | 1 | 1750040 | 1214168 | 1.44 |
| server-stream | 1024 | 16 | 2567677 | 2336373 | 1.10 |
| server-stream | 1024 | 256 | 2155704 | 2016522 | 1.07 |
| server-stream | 65536 | 1 | 29563 | 25684 | 1.15 |
| server-stream | 65536 | 16 | 41136 | 47408 | 0.87 |
| server-stream | 65536 | 256 | 18354 | 40112 | 0.46 |
| ping-pong | 0 | 1 | 31896 | 29310 | 1.09 |
| ping-pong | 0 | 16 | 334710 | 247646 | 1.35 |
| ping-pong | 0 | 256 | 1035878 | 706897 | 1.47 |
| ping-pong | 1024 | 1 | 30030 | 28014 | 1.07 |
| ping-pong | 1024 | 16 | 165700 | 200388 | 0.83 |
| ping-pong | 1024 | 256 | 81010 | 221252 | 0.37 |
| ping-pong | 65536 | 1 | 7498 | 9496 | 0.79 |
| ping-pong | 65536 | 16 | 11616 | 31852 | 0.36 |
| ping-pong | 65536 | 256 | 8832 | 25951 | 0.34 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 22864 | 44.2 | 69.6 | 262.7 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 21048 | 46.0 | 63.1 | 77.0 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 120342 | 139.4 | 165.6 | 189.6 | 0 | 12 |  |
| unary | 0 | 16 | tonic | 130203 | 120.1 | 193.5 | 408.3 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 141752 | 1749.0 | 3033.1 | 3477.5 | 0 | 15 |  |
| unary | 0 | 256 | tonic | 167814 | 1451.0 | 3262.5 | 4825.1 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 21020 | 43.5 | 69.5 | 81.4 | 0 | 12 |  |
| unary | 1024 | 1 | tonic | 16292 | 59.5 | 181.8 | 335.9 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 69346 | 213.4 | 362.8 | 586.8 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 91810 | 174.2 | 268.0 | 417.8 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 112590 | 2228.2 | 3254.3 | 4997.1 | 0 | 16 |  |
| unary | 1024 | 256 | tonic | 113832 | 2209.8 | 3770.4 | 5836.8 | 0 | 9 |  |
| unary | 65536 | 1 | grpc-compio | 7162 | 134.0 | 168.6 | 193.5 | 0 | 13 |  |
| unary | 65536 | 1 | tonic | 7008 | 136.8 | 170.9 | 303.6 | 0 | 5 |  |
| unary | 65536 | 16 | grpc-compio | 11136 | 1436.7 | 1654.8 | 3070.0 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 23878 | 653.8 | 1143.8 | 1627.1 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 11489 | 22921.2 | 25247.7 | 25641.0 | 0 | 33 |  |
| unary | 65536 | 256 | tonic | 24370 | 10117.1 | 16162.8 | 18432.0 | 0 | 16 |  |
| server-stream | 0 | 1 | grpc-compio | 8201206 | 0.1 | 0.1 | 0.1 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 11539359 | 0.1 | 0.1 | 0.1 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 15307396 | 0.1 | 0.1 | 0.2 | 0 | 25 |  |
| server-stream | 0 | 16 | tonic | 22759632 | 0.1 | 0.1 | 0.1 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | 13423157 | 0.1 | 0.1 | 0.2 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 23292458 | 0.1 | 0.1 | 0.1 | 0 | 42 |  |
| server-stream | 1024 | 1 | grpc-compio | 1750040 | 0.1 | 8.0 | 14.6 | 0 | 12 |  |
| server-stream | 1024 | 1 | tonic | 1214168 | 0.1 | 18.1 | 45.1 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 2567677 | 0.2 | 112.3 | 136.8 | 0 | 25 |  |
| server-stream | 1024 | 16 | tonic | 2336373 | 0.1 | 88.1 | 417.8 | 0 | 22 |  |
| server-stream | 1024 | 256 | grpc-compio | 2155704 | 0.1 | 2805.8 | 3737.6 | 0 | 90 |  |
| server-stream | 1024 | 256 | tonic | 2016522 | 0.1 | 1590.3 | 3186.7 | 0 | 59 |  |
| server-stream | 65536 | 1 | grpc-compio | 29563 | 31.6 | 65.9 | 75.5 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 25684 | 32.0 | 170.9 | 195.5 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 41136 | 380.9 | 572.9 | 1239.0 | 0 | 23 |  |
| server-stream | 65536 | 16 | tonic | 47408 | 242.0 | 1970.2 | 2648.1 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 18354 | 14499.8 | 16367.6 | 20348.9 | 0 | 103 |  |
| server-stream | 65536 | 256 | tonic | 40112 | 6221.8 | 10559.5 | 12402.7 | 0 | 82 |  |
| ping-pong | 0 | 1 | grpc-compio | 31896 | 30.1 | 42.2 | 48.4 | 0 | 12 |  |
| ping-pong | 0 | 1 | tonic | 29310 | 32.1 | 46.9 | 290.3 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 334710 | 50.0 | 64.4 | 103.6 | 0 | 12 |  |
| ping-pong | 0 | 16 | tonic | 247646 | 65.3 | 102.4 | 136.2 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 1035878 | 237.4 | 403.5 | 512.5 | 0 | 17 |  |
| ping-pong | 0 | 256 | tonic | 706897 | 344.8 | 757.8 | 1085.4 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 30030 | 31.9 | 46.6 | 281.6 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 28014 | 34.7 | 48.4 | 195.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 165700 | 89.3 | 235.9 | 321.5 | 0 | 13 |  |
| ping-pong | 1024 | 16 | tonic | 200388 | 83.6 | 124.2 | 185.7 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 81010 | 3297.3 | 3528.7 | 3975.2 | 0 | 18 |  |
| ping-pong | 1024 | 256 | tonic | 221252 | 1094.7 | 1818.6 | 2580.5 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 7498 | 124.0 | 170.9 | 399.9 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 9496 | 104.2 | 138.1 | 177.0 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 11616 | 1395.7 | 1646.6 | 2252.8 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 31852 | 508.2 | 902.7 | 1396.7 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 8832 | 29573.1 | 31785.0 | 31801.3 | 0 | 46 |  |
| ping-pong | 65536 | 256 | tonic | 25951 | 9404.4 | 15695.9 | 19185.7 | 0 | 57 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-29 10:09 UTC, commit `a7283b76`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 9.55 5.61 2.69.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 24380 | 39 / 61 | 11527 | 83 / 114 | 2.13 | 3 of 3 |
| unary_qps | 242264 | 1061 / 2409 | 85754 | 2825 / 6699 | 2.80 | 3 of 3 |
| streaming_ping_pong | 32168 | 30 / 43 | 13659 | 72 / 93 | 2.36 | 3 of 3 |
| streaming_qps | 979765 | 252 / 542 | 144543 | 1686 / 3881 | 6.59 | 3 of 3 |
| unary_qps_1KiB | 115870 | 2057 / 5275 | 76333 | 3171 / 7499 | 1.49 | 3 of 3 |
| streaming_qps_64KiB | 22439 | 676 / 1345 | 29868 | 494 / 1263 | 0.74 | 0 of 3 |
<!-- qps:end -->
