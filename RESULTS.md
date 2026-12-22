# Benchmark results

Written by `benches/run.sh` on 2026-12-22 09:38 UTC, commit `0d331067`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V74 80-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run ended: 3.39 2.52 1.19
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
| unary | 0 | 1 | 10064 | 11555 | 0.87 |
| unary | 0 | 16 | 59132 | 86562 | 0.68 |
| unary | 0 | 256 | 132277 | 109734 | 1.21 |
| unary | 1024 | 1 | 8913 | 9868 | 0.90 |
| unary | 1024 | 16 | 57282 | 59122 | 0.97 |
| unary | 1024 | 256 | 38914 | 77750 | 0.50 |
| unary | 65536 | 1 | 4630 | 4437 | 1.04 |
| unary | 65536 | 16 | 8036 | 16136 | 0.50 |
| unary | 65536 | 256 | 12544 | 16502 | 0.76 |
| server-stream | 0 | 1 | 6931046 | 9136468 | 0.76 |
| server-stream | 0 | 16 | 11741614 | 18054203 | 0.65 |
| server-stream | 0 | 256 | 9681732 | 18047068 | 0.54 |
| server-stream | 1024 | 1 | 1066760 | 947103 | 1.13 |
| server-stream | 1024 | 16 | 1386362 | 1618749 | 0.86 |
| server-stream | 1024 | 256 | 1760804 | 1564436 | 1.13 |
| server-stream | 65536 | 1 | 22630 | 20084 | 1.13 |
| server-stream | 65536 | 16 | 14888 | 32289 | 0.46 |
| server-stream | 65536 | 256 | 24952 | 30846 | 0.81 |
| ping-pong | 0 | 1 | 22792 | 22880 | 1.00 |
| ping-pong | 0 | 16 | 199860 | 192502 | 1.04 |
| ping-pong | 0 | 256 | 672804 | 506556 | 1.33 |
| ping-pong | 1024 | 1 | 21905 | 20472 | 1.07 |
| ping-pong | 1024 | 16 | 122420 | 153795 | 0.80 |
| ping-pong | 1024 | 256 | 75728 | 173265 | 0.44 |
| ping-pong | 65536 | 1 | 5356 | 7706 | 0.70 |
| ping-pong | 65536 | 16 | 8024 | 22250 | 0.36 |
| ping-pong | 65536 | 256 | 12096 | 19661 | 0.62 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 10064 | 82.0 | 150.1 | 168.6 | 0 | 7 |  |
| unary | 0 | 1 | tonic | 11555 | 85.3 | 115.9 | 152.2 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 59132 | 258.4 | 396.3 | 705.5 | 0 | 8 |  |
| unary | 0 | 16 | tonic | 86562 | 180.7 | 289.8 | 460.0 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 132277 | 1870.8 | 2979.8 | 3029.0 | 0 | 13 |  |
| unary | 0 | 256 | tonic | 109734 | 2279.4 | 4112.4 | 5529.6 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 8913 | 94.2 | 165.0 | 176.0 | 0 | 7 |  |
| unary | 1024 | 1 | tonic | 9868 | 102.7 | 129.4 | 150.7 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 57282 | 270.1 | 486.1 | 731.6 | 0 | 9 |  |
| unary | 1024 | 16 | tonic | 59122 | 267.0 | 430.1 | 809.0 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 38914 | 6340.6 | 8372.2 | 9691.1 | 0 | 12 |  |
| unary | 1024 | 256 | tonic | 77750 | 3233.8 | 5361.7 | 7098.4 | 0 | 9 |  |
| unary | 65536 | 1 | grpc-compio | 4630 | 192.5 | 286.2 | 307.2 | 0 | 9 |  |
| unary | 65536 | 1 | tonic | 4437 | 214.0 | 437.0 | 691.2 | 0 | 5 |  |
| unary | 65536 | 16 | grpc-compio | 8036 | 1990.7 | 2342.9 | 2433.0 | 0 | 10 |  |
| unary | 65536 | 16 | tonic | 16136 | 980.0 | 1659.9 | 2199.6 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 12544 | 20299.8 | 24903.7 | 28229.6 | 0 | 30 |  |
| unary | 65536 | 256 | tonic | 16502 | 14630.9 | 25952.3 | 34308.1 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6931046 | 0.1 | 0.2 | 0.2 | 0 | 8 |  |
| server-stream | 0 | 1 | tonic | 9136468 | 0.1 | 0.1 | 1.5 | 0 | 5 |  |
| server-stream | 0 | 16 | grpc-compio | 11741614 | 0.1 | 0.2 | 0.2 | 0 | 22 |  |
| server-stream | 0 | 16 | tonic | 18054203 | 0.1 | 0.1 | 0.1 | 0 | 13 |  |
| server-stream | 0 | 256 | grpc-compio | 9681732 | 0.1 | 0.2 | 0.2 | 0 | 76 |  |
| server-stream | 0 | 256 | tonic | 18047068 | 0.1 | 0.1 | 0.1 | 0 | 43 |  |
| server-stream | 1024 | 1 | grpc-compio | 1066760 | 0.2 | 14.0 | 20.9 | 0 | 8 |  |
| server-stream | 1024 | 1 | tonic | 947103 | 0.1 | 23.1 | 57.2 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1386362 | 0.3 | 213.6 | 360.2 | 0 | 21 |  |
| server-stream | 1024 | 16 | tonic | 1618749 | 0.2 | 130.2 | 945.7 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 1760804 | 0.3 | 2662.4 | 4472.8 | 0 | 79 |  |
| server-stream | 1024 | 256 | tonic | 1564436 | 0.2 | 2238.5 | 4636.7 | 0 | 60 |  |
| server-stream | 65536 | 1 | grpc-compio | 22630 | 39.2 | 91.1 | 106.7 | 0 | 9 |  |
| server-stream | 65536 | 1 | tonic | 20084 | 43.4 | 190.2 | 286.0 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 14888 | 917.0 | 1450.0 | 1776.6 | 0 | 18 |  |
| server-stream | 65536 | 16 | tonic | 32289 | 350.0 | 2904.1 | 3889.2 | 0 | 18 |  |
| server-stream | 65536 | 256 | grpc-compio | 24952 | 10346.5 | 12156.9 | 13901.8 | 0 | 100 |  |
| server-stream | 65536 | 256 | tonic | 30846 | 8118.3 | 13885.4 | 16539.6 | 0 | 82 |  |
| ping-pong | 0 | 1 | grpc-compio | 22792 | 38.0 | 69.2 | 79.5 | 0 | 8 |  |
| ping-pong | 0 | 1 | tonic | 22880 | 42.8 | 61.0 | 67.5 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 199860 | 83.1 | 110.0 | 133.8 | 0 | 9 |  |
| ping-pong | 0 | 16 | tonic | 192502 | 83.0 | 135.7 | 230.9 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 672804 | 356.6 | 505.6 | 699.9 | 0 | 13 |  |
| ping-pong | 0 | 256 | tonic | 506556 | 483.1 | 1041.4 | 1728.5 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 21905 | 40.2 | 72.2 | 80.9 | 0 | 8 |  |
| ping-pong | 1024 | 1 | tonic | 20472 | 46.8 | 67.8 | 285.7 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 122420 | 128.2 | 169.1 | 286.5 | 0 | 9 |  |
| ping-pong | 1024 | 16 | tonic | 153795 | 107.8 | 168.7 | 292.9 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 75728 | 2977.8 | 5709.8 | 6541.3 | 0 | 14 |  |
| ping-pong | 1024 | 256 | tonic | 173265 | 1422.3 | 2297.9 | 3221.5 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 5356 | 173.4 | 252.2 | 344.8 | 0 | 9 |  |
| ping-pong | 65536 | 1 | tonic | 7706 | 125.8 | 164.5 | 199.3 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 8024 | 2004.0 | 2334.7 | 2445.3 | 0 | 11 |  |
| ping-pong | 65536 | 16 | tonic | 22250 | 695.8 | 1907.7 | 2773.0 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 12096 | 21135.4 | 22970.4 | 24002.6 | 0 | 44 |  |
| ping-pong | 65536 | 256 | tonic | 19661 | 12492.8 | 20103.2 | 23527.4 | 0 | 58 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-22 09:42 UTC, commit `0d331067`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 7.60 5.11 2.58.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 10168 | 83 / 150 | 6646 | 148 / 182 | 1.53 | 3 of 3 |
| unary_qps | 142684 | 1658 / 4084 | 57150 | 4216 / 10194 | 2.50 | 3 of 3 |
| streaming_ping_pong | 23915 | 37 / 66 | 10009 | 97 / 129 | 2.36 | 3 of 3 |
| streaming_qps | 641121 | 365 / 1013 | 106434 | 2283 / 5263 | 6.18 | 3 of 3 |
| unary_qps_1KiB | 71221 | 3508 / 7921 | 50540 | 4779 / 11391 | 1.43 | 3 of 3 |
| streaming_qps_64KiB | 15412 | 969 / 1979 | 21136 | 713 / 1593 | 0.71 | 0 of 3 |
<!-- qps:end -->
