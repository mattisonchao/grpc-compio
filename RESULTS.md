# Benchmark results

Written by `benches/run.sh` on 2026-12-27 09:37 UTC, commit `d8c560bf`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V74 80-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.30 3.00 1.85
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
| unary | 0 | 1 | 10690 | 11898 | 0.90 |
| unary | 0 | 16 | 59866 | 74748 | 0.80 |
| unary | 0 | 256 | 101691 | 120460 | 0.84 |
| unary | 1024 | 1 | 8935 | 10247 | 0.87 |
| unary | 1024 | 16 | 58244 | 52557 | 1.11 |
| unary | 1024 | 256 | 57530 | 79237 | 0.73 |
| unary | 65536 | 1 | 4945 | 4464 | 1.11 |
| unary | 65536 | 16 | 7568 | 15939 | 0.47 |
| unary | 65536 | 256 | 8960 | 16687 | 0.54 |
| server-stream | 0 | 1 | 6448550 | 9583236 | 0.67 |
| server-stream | 0 | 16 | 11430542 | 18294342 | 0.62 |
| server-stream | 0 | 256 | 11315020 | 18346440 | 0.62 |
| server-stream | 1024 | 1 | 1121584 | 1009312 | 1.11 |
| server-stream | 1024 | 16 | 1675116 | 1652687 | 1.01 |
| server-stream | 1024 | 256 | 925760 | 1589532 | 0.58 |
| server-stream | 65536 | 1 | 22658 | 21826 | 1.04 |
| server-stream | 65536 | 16 | 17104 | 34019 | 0.50 |
| server-stream | 65536 | 256 | 27194 | 31102 | 0.87 |
| ping-pong | 0 | 1 | 24000 | 22965 | 1.05 |
| ping-pong | 0 | 16 | 225778 | 185117 | 1.22 |
| ping-pong | 0 | 256 | 693632 | 538731 | 1.29 |
| ping-pong | 1024 | 1 | 23598 | 22634 | 1.04 |
| ping-pong | 1024 | 16 | 126137 | 160210 | 0.79 |
| ping-pong | 1024 | 256 | 124222 | 187464 | 0.66 |
| ping-pong | 65536 | 1 | 5746 | 8256 | 0.70 |
| ping-pong | 65536 | 16 | 8592 | 25463 | 0.34 |
| ping-pong | 65536 | 256 | 8844 | 21133 | 0.42 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 10690 | 81.3 | 152.4 | 158.1 | 0 | 13 |  |
| unary | 0 | 1 | tonic | 11898 | 81.3 | 114.6 | 129.5 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 59866 | 278.5 | 332.8 | 382.0 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 74748 | 207.0 | 351.2 | 551.9 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 101691 | 2512.9 | 3776.5 | 4628.5 | 0 | 16 |  |
| unary | 0 | 256 | tonic | 120460 | 2049.0 | 3924.0 | 5132.3 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 8935 | 92.4 | 166.1 | 173.7 | 0 | 12 |  |
| unary | 1024 | 1 | tonic | 10247 | 95.0 | 162.3 | 345.1 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 58244 | 267.3 | 393.2 | 519.9 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 52557 | 288.0 | 689.7 | 1293.3 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 57530 | 4509.7 | 6697.0 | 7278.6 | 0 | 17 |  |
| unary | 1024 | 256 | tonic | 79237 | 3168.3 | 5554.2 | 7807.0 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 4945 | 186.4 | 367.4 | 540.2 | 0 | 13 |  |
| unary | 65536 | 1 | tonic | 4464 | 216.2 | 263.2 | 283.6 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 7568 | 2148.4 | 2502.7 | 2678.8 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 15939 | 995.8 | 1625.1 | 1995.8 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 8960 | 26902.5 | 35979.3 | 36929.5 | 0 | 33 |  |
| unary | 65536 | 256 | tonic | 16687 | 14614.5 | 24789.0 | 29818.9 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6448550 | 0.1 | 0.1 | 0.2 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 9583236 | 0.1 | 0.1 | 0.2 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 11430542 | 0.1 | 0.2 | 0.2 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 18294342 | 0.1 | 0.1 | 0.1 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | 11315020 | 0.1 | 0.2 | 0.2 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 18346440 | 0.1 | 0.1 | 0.1 | 0 | 44 |  |
| server-stream | 1024 | 1 | grpc-compio | 1121584 | 0.2 | 10.2 | 19.7 | 0 | 14 |  |
| server-stream | 1024 | 1 | tonic | 1009312 | 0.1 | 22.5 | 63.7 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1675116 | 0.3 | 175.6 | 234.4 | 0 | 26 |  |
| server-stream | 1024 | 16 | tonic | 1652687 | 0.2 | 125.7 | 660.0 | 0 | 22 |  |
| server-stream | 1024 | 256 | grpc-compio | 925760 | 0.3 | 6385.7 | 8831.0 | 0 | 86 |  |
| server-stream | 1024 | 256 | tonic | 1589532 | 0.2 | 2068.5 | 4137.0 | 0 | 59 |  |
| server-stream | 65536 | 1 | grpc-compio | 22658 | 38.0 | 99.5 | 115.6 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 21826 | 41.9 | 147.6 | 244.5 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 17104 | 848.9 | 1372.2 | 1418.2 | 0 | 23 |  |
| server-stream | 65536 | 16 | tonic | 34019 | 324.4 | 2818.0 | 3676.2 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 27194 | 9412.6 | 10567.7 | 12558.3 | 0 | 105 |  |
| server-stream | 65536 | 256 | tonic | 31102 | 8003.6 | 13729.8 | 16105.5 | 0 | 82 |  |
| ping-pong | 0 | 1 | grpc-compio | 24000 | 37.5 | 65.1 | 76.0 | 0 | 13 |  |
| ping-pong | 0 | 1 | tonic | 22965 | 42.4 | 60.7 | 67.4 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 225778 | 70.0 | 95.2 | 112.4 | 0 | 12 |  |
| ping-pong | 0 | 16 | tonic | 185117 | 86.1 | 142.8 | 250.6 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 693632 | 347.9 | 486.7 | 623.1 | 0 | 18 |  |
| ping-pong | 0 | 256 | tonic | 538731 | 455.2 | 930.8 | 1332.2 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 23598 | 37.9 | 67.7 | 78.1 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 22634 | 42.9 | 62.1 | 67.8 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 126137 | 123.1 | 163.6 | 296.2 | 0 | 14 |  |
| ping-pong | 1024 | 16 | tonic | 160210 | 103.2 | 160.0 | 245.4 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 124222 | 2048.0 | 2281.5 | 3436.5 | 0 | 19 |  |
| ping-pong | 1024 | 256 | tonic | 187464 | 1341.4 | 2074.6 | 3074.0 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 5746 | 162.8 | 239.7 | 265.2 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 8256 | 117.1 | 153.2 | 170.4 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 8592 | 1790.0 | 2644.0 | 3196.9 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 25463 | 638.0 | 1042.9 | 1793.0 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 8844 | 28278.8 | 36569.1 | 36601.9 | 0 | 49 |  |
| ping-pong | 65536 | 256 | tonic | 21133 | 11558.9 | 18858.0 | 22429.7 | 0 | 56 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-27 09:41 UTC, commit `d8c560bf`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.09 5.58 3.20.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 10420 | 81 / 150 | 6591 | 147 / 186 | 1.59 | 3 of 3 |
| unary_qps | 146024 | 1638 / 4269 | 60595 | 3968 / 9515 | 2.41 | 3 of 3 |
| streaming_ping_pong | 24405 | 37 / 64 | 10034 | 98 / 126 | 2.43 | 3 of 3 |
| streaming_qps | 662389 | 359 / 861 | 110020 | 2213 / 4966 | 6.02 | 3 of 3 |
| unary_qps_1KiB | 75878 | 3284 / 7415 | 54253 | 4445 / 10593 | 1.41 | 3 of 3 |
| streaming_qps_64KiB | 15808 | 940 / 1810 | 23309 | 653 / 1374 | 0.68 | 0 of 3 |
<!-- qps:end -->
