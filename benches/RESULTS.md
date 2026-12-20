# Benchmark results

Written by `benches/run.sh` on 2026-12-19 06:34 UTC, commit `cb6db6b`.

- CPUs: 18 (Apple), aarch64
- Kernel: Linux 6.18.64
- Memory: 35.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run started: 32.31 33.17 36.01. Other work shared the machine
  throughout (other cargo builds and another server process), so these numbers are noisier
  than usual.
- Load average when the run ended: 19.36 28.81 34.19
- Server and client on the same machine over loopback, 4 cores each:
  grpc-compio with one compio runtime and `SO_REUSEPORT` listener per core,
  tonic 0.14 on a tokio multi-thread runtime with 4 workers.
  Each client has one channel per core.
- 0.3 s warm-up, then 1 s measured per workload; a fresh server each time.
- Latency in µs. For server streaming, QPS counts received messages and latency is the
  time between them. Concurrency is calls (or streams) in flight over all client cores.
- Short runs on a shared machine: treat differences under ~20% as noise.

## Throughput

| RPC | Size (B) | Concurrency | grpc-compio QPS | tonic QPS | grpc-compio / tonic |
|---|--:|--:|--:|--:|--:|
| unary | 0 | 1 | 10701 | 9091 | 1.18 |
| unary | 0 | 16 | 141732 | 94500 | 1.50 |
| unary | 0 | 256 | 338536 | 158026 | 2.14 |
| unary | 1024 | 1 | 13273 | 11732 | 1.13 |
| unary | 1024 | 16 | 106316 | 104578 | 1.02 |
| unary | 1024 | 256 | 219165 | 140711 | 1.56 |
| unary | 65536 | 1 | 8526 | 8431 | 1.01 |
| unary | 65536 | 16 | 27116 | 40239 | 0.67 |
| unary | 65536 | 256 | 45073 | 45420 | 0.99 |
| server-stream | 0 | 1 | 13203656 | 15775548 | 0.84 |
| server-stream | 0 | 16 | 32386390 | 41933799 | 0.77 |
| server-stream | 0 | 256 | 22014064 | 43766649 | 0.50 |
| server-stream | 1024 | 1 | 1027482 | 1032880 | 0.99 |
| server-stream | 1024 | 16 | 2052697 | 4752673 | 0.43 |
| server-stream | 1024 | 256 | 4018474 | 5172989 | 0.78 |
| server-stream | 65536 | 1 | 42699 | 37031 | 1.15 |
| server-stream | 65536 | 16 | 47894 | 115301 | 0.42 |
| server-stream | 65536 | 256 | 76331 | 102924 | 0.74 |
| ping-pong | 0 | 1 | 19758 | 12748 | 1.55 |
| ping-pong | 0 | 16 | 288684 | 130222 | 2.22 |
| ping-pong | 0 | 256 | 1117440 | 698259 | 1.60 |
| ping-pong | 1024 | 1 | 21364 | 14174 | 1.51 |
| ping-pong | 1024 | 16 | 156650 | 170148 | 0.92 |
| ping-pong | 1024 | 256 | 257449 | 512715 | 0.50 |
| ping-pong | 65536 | 1 | 9935 | 12442 | 0.80 |
| ping-pong | 65536 | 16 | 43232 | 59061 | 0.73 |
| ping-pong | 65536 | 256 | 56260 | 64012 | 0.88 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 10701 | 87.6 | 266.0 | 796.7 | 0 | 4 |  |
| unary | 0 | 1 | tonic | 9091 | 104.6 | 239.0 | 424.7 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 141732 | 108.7 | 238.2 | 549.4 | 0 | 4 |  |
| unary | 0 | 16 | tonic | 94500 | 145.5 | 581.6 | 1801.2 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 338536 | 718.3 | 1422.3 | 2842.6 | 0 | 8 |  |
| unary | 0 | 256 | tonic | 158026 | 1526.8 | 4020.2 | 7368.7 | 0 | 11 |  |
| unary | 1024 | 1 | grpc-compio | 13273 | 64.1 | 204.3 | 351.5 | 0 | 4 |  |
| unary | 1024 | 1 | tonic | 11732 | 82.0 | 201.2 | 326.4 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 106316 | 139.1 | 334.3 | 1002.5 | 0 | 5 |  |
| unary | 1024 | 16 | tonic | 104578 | 141.8 | 347.9 | 599.0 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 219165 | 995.3 | 2060.3 | 3641.3 | 0 | 6 |  |
| unary | 1024 | 256 | tonic | 140711 | 1739.8 | 3878.9 | 5435.4 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 8526 | 101.2 | 258.6 | 466.2 | 0 | 4 |  |
| unary | 65536 | 1 | tonic | 8431 | 103.6 | 269.6 | 430.1 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 27116 | 608.8 | 1096.7 | 1372.2 | 0 | 6 |  |
| unary | 65536 | 16 | tonic | 40239 | 360.4 | 1091.6 | 3514.4 | 0 | 8 |  |
| unary | 65536 | 256 | grpc-compio | 45073 | 4792.3 | 12705.8 | 16941.1 | 0 | 29 |  |
| unary | 65536 | 256 | tonic | 45420 | 5533.7 | 9388.0 | 11247.6 | 0 | 16 |  |
| server-stream | 0 | 1 | grpc-compio | 13203656 | 0.0 | 0.1 | 0.4 | 0 | 5 |  |
| server-stream | 0 | 1 | tonic | 15775548 | 0.0 | 0.0 | 0.2 | 0 | 9 |  |
| server-stream | 0 | 16 | grpc-compio | 32386390 | 0.0 | 0.1 | 0.6 | 0 | 16 |  |
| server-stream | 0 | 16 | tonic | 41933799 | 0.0 | 0.1 | 0.4 | 0 | 16 |  |
| server-stream | 0 | 256 | grpc-compio | 22014064 | 0.1 | 0.1 | 0.7 | 0 | 122 |  |
| server-stream | 0 | 256 | tonic | 43766649 | 0.0 | 0.1 | 0.3 | 0 | 44 |  |
| server-stream | 1024 | 1 | grpc-compio | 1027482 | 0.1 | 6.9 | 137.3 | 0 | 5 |  |
| server-stream | 1024 | 1 | tonic | 1032880 | 0.1 | 1.3 | 133.4 | 0 | 7 |  |
| server-stream | 1024 | 16 | grpc-compio | 2052697 | 0.2 | 174.6 | 827.9 | 0 | 17 |  |
| server-stream | 1024 | 16 | tonic | 4752673 | 0.1 | 54.5 | 691.2 | 0 | 25 |  |
| server-stream | 1024 | 256 | grpc-compio | 4018474 | 0.1 | 1473.5 | 4530.2 | 0 | 117 |  |
| server-stream | 1024 | 256 | tonic | 5172989 | 0.1 | 1377.3 | 3518.5 | 0 | 78 |  |
| server-stream | 65536 | 1 | grpc-compio | 42699 | 17.2 | 96.3 | 162.4 | 0 | 5 |  |
| server-stream | 65536 | 1 | tonic | 37031 | 4.3 | 256.3 | 554.0 | 0 | 7 |  |
| server-stream | 65536 | 16 | grpc-compio | 47894 | 316.7 | 807.4 | 2230.3 | 0 | 15 |  |
| server-stream | 65536 | 16 | tonic | 115301 | 14.6 | 1377.3 | 2842.6 | 0 | 18 |  |
| server-stream | 65536 | 256 | grpc-compio | 76331 | 2525.2 | 11059.2 | 17236.0 | 0 | 124 |  |
| server-stream | 65536 | 256 | tonic | 102924 | 2279.4 | 8122.4 | 13090.8 | 0 | 100 |  |
| ping-pong | 0 | 1 | grpc-compio | 19758 | 41.0 | 170.2 | 298.0 | 0 | 4 |  |
| ping-pong | 0 | 1 | tonic | 12748 | 73.5 | 202.9 | 374.0 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 288684 | 34.0 | 226.8 | 537.6 | 0 | 5 |  |
| ping-pong | 0 | 16 | tonic | 130222 | 98.2 | 475.6 | 2119.7 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 1117440 | 219.3 | 484.9 | 1141.8 | 0 | 9 |  |
| ping-pong | 0 | 256 | tonic | 698259 | 349.4 | 805.4 | 1164.3 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 21364 | 38.8 | 125.2 | 193.2 | 0 | 4 |  |
| ping-pong | 1024 | 1 | tonic | 14174 | 65.8 | 166.7 | 284.4 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 156650 | 95.7 | 238.3 | 350.5 | 0 | 5 |  |
| ping-pong | 1024 | 16 | tonic | 170148 | 82.7 | 255.1 | 491.5 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 257449 | 812.5 | 2410.5 | 5074.9 | 0 | 9 |  |
| ping-pong | 1024 | 256 | tonic | 512715 | 477.4 | 1055.7 | 2668.5 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 9935 | 88.5 | 210.6 | 338.4 | 0 | 4 |  |
| ping-pong | 65536 | 1 | tonic | 12442 | 73.2 | 177.2 | 245.0 | 0 | 4 |  |
| ping-pong | 65536 | 16 | grpc-compio | 43232 | 335.9 | 806.4 | 1132.5 | 0 | 5 |  |
| ping-pong | 65536 | 16 | tonic | 59061 | 236.0 | 1043.5 | 2435.1 | 0 | 11 |  |
| ping-pong | 65536 | 256 | grpc-compio | 56260 | 3909.6 | 8593.4 | 10313.7 | 0 | 36 |  |
| ping-pong | 65536 | 256 | tonic | 64012 | 3686.4 | 10584.1 | 15474.7 | 0 | 64 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-19 09:25 UTC, commit `a0a2965`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (18 CPUs, aarch64) over loopback. 7 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's cores; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 16.42 20.58 23.98.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 19818 | 43 / 157 | 5360 | 152 / 547 | 3.70 | 7 of 7 |
| unary_qps | 409781 | 530 / 2145 | 130123 | 1736 / 5854 | 3.23 | 7 of 7 |
| streaming_ping_pong | 26506 | 32 / 102 | 5999 | 140 / 408 | 4.53 | 7 of 7 |
| streaming_qps | 1227330 | 196 / 580 | 184817 | 1164 / 4420 | 7.02 | 7 of 7 |
| unary_qps_1KiB | 178715 | 1276 / 4473 | 126445 | 1815 / 5825 | 1.68 | 7 of 7 |
| streaming_qps_64KiB | 34947 | 365 / 1373 | 38097 | 353 / 1281 | 1.02 | 4 of 7 |
<!-- qps:end -->
