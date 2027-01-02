# Benchmark results

Written by `benches/run.sh` on 2027-01-02 09:39 UTC, commit `a7283b76`.

- CPUs: 4 (GenuineIntel Intel(R) Xeon(R) 6975P-C), x86_64
- Kernel: Linux 7.0.0-1021-aws
- Memory: 15.3 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 2.84 1.44 0.59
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
| unary | 0 | 1 | 23688 | 20254 | 1.17 |
| unary | 0 | 16 | 128772 | 80629 | 1.60 |
| unary | 0 | 256 | 118768 | 91033 | 1.30 |
| unary | 1024 | 1 | 21146 | 18564 | 1.14 |
| unary | 1024 | 16 | 63748 | 77099 | 0.83 |
| unary | 1024 | 256 | 84700 | 102535 | 0.83 |
| unary | 65536 | 1 | 8496 | 7458 | 1.14 |
| unary | 65536 | 16 | 11972 | 21490 | 0.56 |
| unary | 65536 | 256 | 24320 | 22812 | 1.07 |
| server-stream | 0 | 1 | 7536518 | 10433372 | 0.72 |
| server-stream | 0 | 16 | 13397024 | 20182028 | 0.66 |
| server-stream | 0 | 256 | 11736146 | 20313473 | 0.58 |
| server-stream | 1024 | 1 | 1912168 | 1961160 | 0.98 |
| server-stream | 1024 | 16 | 3133381 | 2931075 | 1.07 |
| server-stream | 1024 | 256 | 2578550 | 2955098 | 0.87 |
| server-stream | 65536 | 1 | 40055 | 37088 | 1.08 |
| server-stream | 65536 | 16 | 52620 | 58428 | 0.90 |
| server-stream | 65536 | 256 | 24100 | 51192 | 0.47 |
| ping-pong | 0 | 1 | 35744 | 25184 | 1.42 |
| ping-pong | 0 | 16 | 387936 | 288182 | 1.35 |
| ping-pong | 0 | 256 | 843798 | 504376 | 1.67 |
| ping-pong | 1024 | 1 | 42036 | 24158 | 1.74 |
| ping-pong | 1024 | 16 | 244967 | 240264 | 1.02 |
| ping-pong | 1024 | 256 | 235858 | 282220 | 0.84 |
| ping-pong | 65536 | 1 | 8535 | 8894 | 0.96 |
| ping-pong | 65536 | 16 | 13220 | 31389 | 0.42 |
| ping-pong | 65536 | 256 | 20416 | 27924 | 0.73 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 23688 | 48.2 | 72.7 | 100.6 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 20254 | 49.6 | 76.5 | 102.2 | 0 | 5 |  |
| unary | 0 | 16 | grpc-compio | 128772 | 103.2 | 203.3 | 265.5 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 80629 | 205.1 | 305.9 | 395.8 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 118768 | 2162.7 | 2517.0 | 2605.1 | 0 | 15 |  |
| unary | 0 | 256 | tonic | 91033 | 2797.6 | 4759.6 | 5791.7 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 21146 | 50.0 | 79.9 | 96.0 | 0 | 13 |  |
| unary | 1024 | 1 | tonic | 18564 | 55.0 | 80.2 | 103.3 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 63748 | 254.5 | 374.3 | 423.9 | 0 | 12 |  |
| unary | 1024 | 16 | tonic | 77099 | 202.9 | 327.7 | 440.6 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 84700 | 2832.4 | 5615.6 | 6840.3 | 0 | 16 |  |
| unary | 1024 | 256 | tonic | 102535 | 2308.1 | 4948.0 | 6459.4 | 0 | 9 |  |
| unary | 65536 | 1 | grpc-compio | 8496 | 110.8 | 164.0 | 224.0 | 0 | 13 |  |
| unary | 65536 | 1 | tonic | 7458 | 128.3 | 198.3 | 442.6 | 0 | 5 |  |
| unary | 65536 | 16 | grpc-compio | 11972 | 1349.6 | 1477.6 | 1962.0 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 21490 | 736.3 | 1333.2 | 1873.9 | 0 | 7 |  |
| unary | 65536 | 256 | grpc-compio | 24320 | 9904.1 | 14368.8 | 14606.3 | 0 | 35 |  |
| unary | 65536 | 256 | tonic | 22812 | 10674.2 | 17514.5 | 20201.5 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 7536518 | 0.1 | 0.1 | 0.2 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 10433372 | 0.1 | 0.1 | 0.2 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 13397024 | 0.1 | 0.2 | 0.2 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 20182028 | 0.1 | 0.1 | 0.1 | 0 | 12 |  |
| server-stream | 0 | 256 | grpc-compio | 11736146 | 0.1 | 0.2 | 0.3 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 20313473 | 0.1 | 0.1 | 0.1 | 0 | 46 |  |
| server-stream | 1024 | 1 | grpc-compio | 1912168 | 0.1 | 7.2 | 11.2 | 0 | 12 |  |
| server-stream | 1024 | 1 | tonic | 1961160 | 0.1 | 10.2 | 45.7 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 3133381 | 0.2 | 81.7 | 109.2 | 0 | 25 |  |
| server-stream | 1024 | 16 | tonic | 2931075 | 0.1 | 143.5 | 931.3 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 2578550 | 0.2 | 1907.7 | 2455.6 | 0 | 80 |  |
| server-stream | 1024 | 256 | tonic | 2955098 | 0.1 | 2398.2 | 3936.3 | 0 | 54 |  |
| server-stream | 65536 | 1 | grpc-compio | 40055 | 20.2 | 54.8 | 65.7 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 37088 | 22.7 | 145.2 | 237.6 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 52620 | 297.5 | 416.0 | 456.7 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 58428 | 111.4 | 1732.6 | 2322.4 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 24100 | 10534.9 | 12640.3 | 14622.7 | 0 | 104 |  |
| server-stream | 65536 | 256 | tonic | 51192 | 4915.2 | 8626.2 | 10428.4 | 0 | 80 |  |
| ping-pong | 0 | 1 | grpc-compio | 35744 | 17.9 | 54.0 | 65.9 | 0 | 12 |  |
| ping-pong | 0 | 1 | tonic | 25184 | 39.2 | 54.6 | 63.1 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 387936 | 28.6 | 82.5 | 93.1 | 0 | 13 |  |
| ping-pong | 0 | 16 | tonic | 288182 | 55.0 | 104.1 | 198.0 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 843798 | 279.6 | 419.3 | 641.5 | 0 | 18 |  |
| ping-pong | 0 | 256 | tonic | 504376 | 481.5 | 977.9 | 1257.5 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 42036 | 16.8 | 53.9 | 68.0 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 24158 | 40.9 | 57.8 | 67.8 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 244967 | 63.1 | 88.8 | 121.5 | 0 | 14 |  |
| ping-pong | 1024 | 16 | tonic | 240264 | 67.8 | 112.6 | 157.4 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 235858 | 1081.3 | 1182.7 | 2138.1 | 0 | 19 |  |
| ping-pong | 1024 | 256 | tonic | 282220 | 887.3 | 1435.6 | 2656.3 | 0 | 10 |  |
| ping-pong | 65536 | 1 | grpc-compio | 8535 | 113.7 | 148.7 | 172.5 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 8894 | 120.7 | 159.6 | 174.2 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 13220 | 1209.3 | 1404.9 | 1545.2 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 31389 | 519.7 | 852.0 | 1207.3 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 20416 | 12353.5 | 16179.2 | 18350.1 | 0 | 48 |  |
| ping-pong | 65536 | 256 | tonic | 27924 | 8740.9 | 14368.8 | 16793.6 | 0 | 62 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2027-01-02 09:43 UTC, commit `a7283b76`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.11 5.08 2.29.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 23891 | 34 / 78 | 8382 | 117 / 177 | 2.86 | 3 of 3 |
| unary_qps | 194734 | 1261 / 3081 | 78494 | 3093 / 7216 | 2.49 | 3 of 3 |
| streaming_ping_pong | 37702 | 16 / 53 | 10873 | 90 / 136 | 3.45 | 3 of 3 |
| streaming_qps | 918860 | 264 / 711 | 143902 | 1691 / 3937 | 6.33 | 3 of 3 |
| unary_qps_1KiB | 114670 | 2172 / 4587 | 72147 | 3385 / 7658 | 1.62 | 3 of 3 |
| streaming_qps_64KiB | 22904 | 674 / 1241 | 28550 | 535 / 1119 | 0.80 | 0 of 3 |
<!-- qps:end -->
