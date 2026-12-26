# Benchmark results

Written by `benches/run.sh` on 2026-12-26 09:07 UTC, commit `d3ecbaca`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V45 96-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.48 1.95 0.86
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
| unary | 0 | 1 | 19016 | 19468 | 0.98 |
| unary | 0 | 16 | 101672 | 123321 | 0.82 |
| unary | 0 | 256 | 141056 | 152958 | 0.92 |
| unary | 1024 | 1 | 17637 | 15514 | 1.14 |
| unary | 1024 | 16 | 59506 | 83377 | 0.71 |
| unary | 1024 | 256 | 85300 | 105844 | 0.81 |
| unary | 65536 | 1 | 7062 | 6671 | 1.06 |
| unary | 65536 | 16 | 14120 | 23778 | 0.59 |
| unary | 65536 | 256 | 15680 | 21740 | 0.72 |
| server-stream | 0 | 1 | 7564760 | 10989149 | 0.69 |
| server-stream | 0 | 16 | 13630667 | 22022565 | 0.62 |
| server-stream | 0 | 256 | 12219520 | 22109269 | 0.55 |
| server-stream | 1024 | 1 | 1573746 | 1115248 | 1.41 |
| server-stream | 1024 | 16 | 3239709 | 2116991 | 1.53 |
| server-stream | 1024 | 256 | 982496 | 1801130 | 0.55 |
| server-stream | 65536 | 1 | 28778 | 23670 | 1.22 |
| server-stream | 65536 | 16 | 20192 | 42746 | 0.47 |
| server-stream | 65536 | 256 | 17275 | 36974 | 0.47 |
| ping-pong | 0 | 1 | 29104 | 28013 | 1.04 |
| ping-pong | 0 | 16 | 306640 | 224002 | 1.37 |
| ping-pong | 0 | 256 | 939442 | 637396 | 1.47 |
| ping-pong | 1024 | 1 | 29482 | 27228 | 1.08 |
| ping-pong | 1024 | 16 | 96700 | 190197 | 0.51 |
| ping-pong | 1024 | 256 | 164924 | 207792 | 0.79 |
| ping-pong | 65536 | 1 | 6932 | 9392 | 0.74 |
| ping-pong | 65536 | 16 | 15107 | 29600 | 0.51 |
| ping-pong | 65536 | 256 | 9468 | 25056 | 0.38 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 19016 | 47.4 | 81.3 | 332.8 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 19468 | 50.0 | 67.6 | 92.3 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 101672 | 161.8 | 193.4 | 263.7 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 123321 | 127.1 | 204.5 | 378.1 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 141056 | 1790.0 | 2205.7 | 3053.6 | 0 | 15 |  |
| unary | 0 | 256 | tonic | 152958 | 1639.4 | 2924.5 | 3770.4 | 0 | 7 |  |
| unary | 1024 | 1 | grpc-compio | 17637 | 52.0 | 83.4 | 152.2 | 0 | 11 |  |
| unary | 1024 | 1 | tonic | 15514 | 65.2 | 82.2 | 101.5 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 59506 | 253.8 | 417.8 | 544.3 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 83377 | 191.0 | 299.0 | 533.0 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 85300 | 2768.9 | 5939.2 | 8007.7 | 0 | 17 |  |
| unary | 1024 | 256 | tonic | 105844 | 2379.8 | 4106.2 | 7249.9 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 7062 | 132.4 | 191.2 | 218.1 | 0 | 12 |  |
| unary | 65536 | 1 | tonic | 6671 | 142.8 | 319.2 | 555.5 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 14120 | 1130.5 | 1379.3 | 1952.8 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 23778 | 647.2 | 1223.7 | 1763.3 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 15680 | 16212.0 | 19038.2 | 20217.9 | 0 | 37 |  |
| unary | 65536 | 256 | tonic | 21740 | 11223.0 | 19939.3 | 27525.1 | 0 | 16 |  |
| server-stream | 0 | 1 | grpc-compio | 7564760 | 0.1 | 0.1 | 0.1 | 0 | 12 |  |
| server-stream | 0 | 1 | tonic | 10989149 | 0.1 | 0.1 | 1.2 | 0 | 5 |  |
| server-stream | 0 | 16 | grpc-compio | 13630667 | 0.1 | 0.2 | 0.2 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 22022565 | 0.1 | 0.1 | 0.1 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | 12219520 | 0.1 | 0.2 | 0.2 | 0 | 80 |  |
| server-stream | 0 | 256 | tonic | 22109269 | 0.1 | 0.1 | 0.1 | 0 | 45 |  |
| server-stream | 1024 | 1 | grpc-compio | 1573746 | 0.2 | 9.2 | 11.7 | 0 | 12 |  |
| server-stream | 1024 | 1 | tonic | 1115248 | 0.1 | 20.2 | 53.1 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 3239709 | 0.2 | 85.0 | 129.9 | 0 | 25 |  |
| server-stream | 1024 | 16 | tonic | 2116991 | 0.1 | 97.9 | 505.1 | 0 | 22 |  |
| server-stream | 1024 | 256 | grpc-compio | 982496 | 0.2 | 5824.5 | 7438.3 | 0 | 85 |  |
| server-stream | 1024 | 256 | tonic | 1801130 | 0.1 | 2009.1 | 3926.0 | 0 | 60 |  |
| server-stream | 65536 | 1 | grpc-compio | 28778 | 28.7 | 77.6 | 119.6 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 23670 | 33.3 | 196.7 | 258.7 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 20192 | 736.3 | 1026.0 | 1879.0 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 42746 | 268.8 | 2170.9 | 2893.8 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 17275 | 14065.7 | 18284.5 | 22134.8 | 0 | 105 |  |
| server-stream | 65536 | 256 | tonic | 36974 | 6762.5 | 11542.5 | 13680.6 | 0 | 80 |  |
| ping-pong | 0 | 1 | grpc-compio | 29104 | 33.1 | 46.0 | 54.1 | 0 | 12 |  |
| ping-pong | 0 | 1 | tonic | 28013 | 34.9 | 47.7 | 52.0 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 306640 | 50.8 | 71.2 | 80.9 | 0 | 12 |  |
| ping-pong | 0 | 16 | tonic | 224002 | 71.9 | 114.4 | 183.9 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 939442 | 265.5 | 336.1 | 368.4 | 0 | 16 |  |
| ping-pong | 0 | 256 | tonic | 637396 | 383.0 | 826.9 | 1191.9 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 29482 | 33.2 | 44.5 | 52.4 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 27228 | 36.0 | 49.5 | 55.9 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 96700 | 163.1 | 224.6 | 234.5 | 0 | 12 |  |
| ping-pong | 1024 | 16 | tonic | 190197 | 87.0 | 135.3 | 239.0 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 164924 | 1546.2 | 1686.5 | 1943.6 | 0 | 19 |  |
| ping-pong | 1024 | 256 | tonic | 207792 | 1197.1 | 1915.9 | 3018.8 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 6932 | 131.5 | 268.5 | 575.5 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 9392 | 106.0 | 125.5 | 148.4 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 15107 | 1048.6 | 1265.7 | 1947.6 | 0 | 16 |  |
| ping-pong | 65536 | 16 | tonic | 29600 | 538.1 | 973.3 | 1561.6 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 9468 | 27770.9 | 31555.6 | 31686.7 | 0 | 48 |  |
| ping-pong | 65536 | 256 | tonic | 25056 | 9773.1 | 15810.6 | 18677.8 | 0 | 56 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-26 09:11 UTC, commit `d3ecbaca`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 7.31 4.85 2.33.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 19551 | 47 / 76 | 10890 | 90 / 119 | 1.78 | 3 of 3 |
| unary_qps | 225702 | 1111 / 2549 | 79350 | 3017 / 7395 | 2.84 | 3 of 3 |
| streaming_ping_pong | 29786 | 32 / 46 | 12891 | 76 / 97 | 2.34 | 3 of 3 |
| streaming_qps | 917771 | 272 / 624 | 135071 | 1801 / 4125 | 6.79 | 3 of 3 |
| unary_qps_1KiB | 106106 | 2112 / 6211 | 68226 | 3526 / 8613 | 1.52 | 3 of 3 |
| streaming_qps_64KiB | 22977 | 688 / 1274 | 29693 | 502 / 1198 | 0.77 | 0 of 3 |
<!-- qps:end -->
