# Benchmark results

Written by `benches/run.sh` on 2026-12-30 09:56 UTC, commit `a7283b76`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V74 80-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.20 1.73 0.71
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
| unary | 0 | 1 | 12874 | 11846 | 1.09 |
| unary | 0 | 16 | 62122 | 87349 | 0.71 |
| unary | 0 | 256 | 101655 | 109030 | 0.93 |
| unary | 1024 | 1 | 10932 | 10230 | 1.07 |
| unary | 1024 | 16 | 50780 | 54474 | 0.93 |
| unary | 1024 | 256 | 59323 | 77126 | 0.77 |
| unary | 65536 | 1 | 4827 | 4498 | 1.07 |
| unary | 65536 | 16 | 10568 | 17734 | 0.60 |
| unary | 65536 | 256 | 11840 | 16695 | 0.71 |
| server-stream | 0 | 1 | 7084773 | 9480363 | 0.75 |
| server-stream | 0 | 16 | 12195866 | 18304490 | 0.67 |
| server-stream | 0 | 256 | 12295482 | 18295757 | 0.67 |
| server-stream | 1024 | 1 | 1070096 | 974488 | 1.10 |
| server-stream | 1024 | 16 | 783074 | 1610364 | 0.49 |
| server-stream | 1024 | 256 | 773944 | 1556178 | 0.50 |
| server-stream | 65536 | 1 | 21419 | 19775 | 1.08 |
| server-stream | 65536 | 16 | 24166 | 33742 | 0.72 |
| server-stream | 65536 | 256 | 25053 | 30382 | 0.82 |
| ping-pong | 0 | 1 | 22705 | 22687 | 1.00 |
| ping-pong | 0 | 16 | 198456 | 182433 | 1.09 |
| ping-pong | 0 | 256 | 688640 | 509400 | 1.35 |
| ping-pong | 1024 | 1 | 20628 | 21537 | 0.96 |
| ping-pong | 1024 | 16 | 88520 | 147176 | 0.60 |
| ping-pong | 1024 | 256 | 116608 | 177238 | 0.66 |
| ping-pong | 65536 | 1 | 5313 | 7680 | 0.69 |
| ping-pong | 65536 | 16 | 11108 | 22063 | 0.50 |
| ping-pong | 65536 | 256 | 11584 | 20570 | 0.56 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 12874 | 70.3 | 135.8 | 150.9 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 11846 | 83.3 | 113.2 | 127.5 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 62122 | 253.2 | 288.8 | 338.2 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 87349 | 179.5 | 281.1 | 412.2 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 101655 | 2437.1 | 3862.5 | 4948.0 | 0 | 16 |  |
| unary | 0 | 256 | tonic | 109030 | 2302.0 | 4085.8 | 5025.8 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 10932 | 80.3 | 154.0 | 212.9 | 0 | 12 |  |
| unary | 1024 | 1 | tonic | 10230 | 98.3 | 125.1 | 151.3 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 50780 | 282.6 | 706.0 | 806.9 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 54474 | 277.2 | 667.6 | 2496.5 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 59323 | 4366.3 | 7254.0 | 10281.0 | 0 | 16 |  |
| unary | 1024 | 256 | tonic | 77126 | 3268.6 | 5353.5 | 7626.8 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 4827 | 191.9 | 281.1 | 323.3 | 0 | 13 |  |
| unary | 65536 | 1 | tonic | 4498 | 215.2 | 261.1 | 285.2 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 10568 | 1488.9 | 1818.6 | 2322.4 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 17734 | 861.7 | 1613.8 | 2240.5 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 11840 | 21479.4 | 25100.3 | 27000.8 | 0 | 35 |  |
| unary | 65536 | 256 | tonic | 16695 | 14729.2 | 23822.3 | 27410.4 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 7084773 | 0.1 | 0.1 | 0.2 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 9480363 | 0.1 | 0.1 | 0.1 | 0 | 5 |  |
| server-stream | 0 | 16 | grpc-compio | 12195866 | 0.1 | 0.2 | 0.2 | 0 | 25 |  |
| server-stream | 0 | 16 | tonic | 18304490 | 0.1 | 0.1 | 0.1 | 0 | 15 |  |
| server-stream | 0 | 256 | grpc-compio | 12295482 | 0.1 | 0.2 | 0.2 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 18295757 | 0.1 | 0.1 | 0.1 | 0 | 45 |  |
| server-stream | 1024 | 1 | grpc-compio | 1070096 | 0.2 | 15.4 | 22.3 | 0 | 13 |  |
| server-stream | 1024 | 1 | tonic | 974488 | 0.1 | 23.1 | 57.2 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 783074 | 0.2 | 397.8 | 469.5 | 0 | 24 |  |
| server-stream | 1024 | 16 | tonic | 1610364 | 0.2 | 128.8 | 677.4 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 773944 | 0.2 | 6897.7 | 10117.1 | 0 | 84 |  |
| server-stream | 1024 | 256 | tonic | 1556178 | 0.2 | 2156.5 | 4313.1 | 0 | 56 |  |
| server-stream | 65536 | 1 | grpc-compio | 21419 | 44.0 | 87.0 | 108.2 | 0 | 12 |  |
| server-stream | 65536 | 1 | tonic | 19775 | 43.2 | 212.0 | 267.0 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 24166 | 650.8 | 927.7 | 2111.5 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 33742 | 340.0 | 2793.5 | 3737.6 | 0 | 18 |  |
| server-stream | 65536 | 256 | grpc-compio | 25053 | 10166.3 | 11288.6 | 12877.8 | 0 | 105 |  |
| server-stream | 65536 | 256 | tonic | 30382 | 8249.3 | 14098.4 | 16465.9 | 0 | 79 |  |
| ping-pong | 0 | 1 | grpc-compio | 22705 | 38.2 | 69.2 | 82.1 | 0 | 13 |  |
| ping-pong | 0 | 1 | tonic | 22687 | 42.9 | 61.1 | 67.0 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 198456 | 84.2 | 109.2 | 130.9 | 0 | 13 |  |
| ping-pong | 0 | 16 | tonic | 182433 | 87.7 | 143.2 | 226.4 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 688640 | 347.6 | 574.0 | 844.3 | 0 | 16 |  |
| ping-pong | 0 | 256 | tonic | 509400 | 483.3 | 1002.5 | 1841.2 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 20628 | 42.2 | 80.8 | 259.1 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 21537 | 45.4 | 63.8 | 71.0 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 88520 | 169.0 | 335.1 | 429.1 | 0 | 13 |  |
| ping-pong | 1024 | 16 | tonic | 147176 | 111.3 | 212.9 | 424.4 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 116608 | 2191.4 | 2435.1 | 3371.0 | 0 | 19 |  |
| ping-pong | 1024 | 256 | tonic | 177238 | 1389.6 | 2177.0 | 2725.9 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 5313 | 175.6 | 258.4 | 410.9 | 0 | 12 |  |
| ping-pong | 65536 | 1 | tonic | 7680 | 127.0 | 161.4 | 185.1 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 11108 | 1412.1 | 2020.4 | 2525.2 | 0 | 16 |  |
| ping-pong | 65536 | 16 | tonic | 22063 | 718.3 | 1288.2 | 1893.4 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 11584 | 22642.7 | 24248.3 | 28033.0 | 0 | 48 |  |
| ping-pong | 65536 | 256 | tonic | 20570 | 11903.0 | 19349.5 | 23281.7 | 0 | 57 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-30 10:00 UTC, commit `a7283b76`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.64 5.26 2.42.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 11427 | 70 / 141 | 6744 | 145 / 185 | 1.66 | 3 of 3 |
| unary_qps | 149146 | 1611 / 3994 | 59321 | 4085 / 9566 | 2.51 | 3 of 3 |
| streaming_ping_pong | 24510 | 36 / 65 | 10246 | 96 / 124 | 2.39 | 3 of 3 |
| streaming_qps | 678523 | 335 / 854 | 109343 | 2227 / 4977 | 6.22 | 3 of 3 |
| unary_qps_1KiB | 76710 | 3164 / 7483 | 54036 | 4497 / 10200 | 1.46 | 3 of 3 |
| streaming_qps_64KiB | 16612 | 904 / 1799 | 22495 | 675 / 1428 | 0.72 | 0 of 3 |
<!-- qps:end -->
