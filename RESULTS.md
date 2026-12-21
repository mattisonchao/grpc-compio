# Benchmark results

Written by `benches/run.sh` on 2026-12-21 09:45 UTC, commit `b3e82a32`.

- CPUs: 4 (GenuineIntel INTEL(R) XEON(R) PLATINUM 8573C), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run ended: 3.10 2.58 1.24
- Server and client on the same machine over loopback, 2 cores each:
  grpc-compio with one compio runtime and `SO_REUSEPORT` listener per core,
  tonic 0.14 on a tokio multi-thread runtime with 2 workers.
  Each client has one channel per core.
- 0.3 s warm-up, then 2 s measured per workload; a fresh server each time.
- Latency in µs. For server streaming, QPS counts received messages and latency is the
  time between them. Concurrency is calls (or streams) in flight over all client cores.
- Short runs on a shared machine: treat differences under ~20% as noise.

## Throughput

| RPC | Size (B) | Concurrency | grpc-compio QPS | tonic QPS | grpc-compio / tonic |
|---|--:|--:|--:|--:|--:|
| unary | 0 | 1 | 12209 | 11850 | 1.03 |
| unary | 0 | 16 | 71631 | 56575 | 1.27 |
| unary | 0 | 256 | 104287 | 74426 | 1.40 |
| unary | 1024 | 1 | 11041 | 9936 | 1.11 |
| unary | 1024 | 16 | 43858 | 50866 | 0.86 |
| unary | 1024 | 256 | 45638 | 66904 | 0.68 |
| unary | 65536 | 1 | 5832 | 4730 | 1.23 |
| unary | 65536 | 16 | 10962 | 15726 | 0.70 |
| unary | 65536 | 256 | 12736 | 15717 | 0.81 |
| server-stream | 0 | 1 | 6322198 | 9316881 | 0.68 |
| server-stream | 0 | 16 | 10680854 | 17324788 | 0.62 |
| server-stream | 0 | 256 | 10055345 | 17886476 | 0.56 |
| server-stream | 1024 | 1 | 1316928 | 1294592 | 1.02 |
| server-stream | 1024 | 16 | 1155425 | 1968460 | 0.59 |
| server-stream | 1024 | 256 | 989278 | 1789989 | 0.55 |
| server-stream | 65536 | 1 | 24604 | 26670 | 0.92 |
| server-stream | 65536 | 16 | 19144 | 38502 | 0.50 |
| server-stream | 65536 | 256 | 18871 | 32786 | 0.58 |
| ping-pong | 0 | 1 | 21437 | 18821 | 1.14 |
| ping-pong | 0 | 16 | 231436 | 195234 | 1.19 |
| ping-pong | 0 | 256 | 639436 | 361384 | 1.77 |
| ping-pong | 1024 | 1 | 20753 | 17612 | 1.18 |
| ping-pong | 1024 | 16 | 117314 | 166022 | 0.71 |
| ping-pong | 1024 | 256 | 65080 | 193330 | 0.34 |
| ping-pong | 65536 | 1 | 5209 | 7810 | 0.67 |
| ping-pong | 65536 | 16 | 9482 | 23471 | 0.40 |
| ping-pong | 65536 | 256 | 8952 | 19918 | 0.45 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 12209 | 75.3 | 125.2 | 190.5 | 0 | 9 |  |
| unary | 0 | 1 | tonic | 11850 | 80.8 | 121.5 | 175.4 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 71631 | 214.7 | 326.4 | 529.4 | 0 | 9 |  |
| unary | 0 | 16 | tonic | 56575 | 280.8 | 457.5 | 732.2 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 104287 | 2293.8 | 3479.6 | 3592.2 | 0 | 12 |  |
| unary | 0 | 256 | tonic | 74426 | 3334.1 | 6271.0 | 7573.5 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 11041 | 83.5 | 134.8 | 194.9 | 0 | 9 |  |
| unary | 1024 | 1 | tonic | 9936 | 99.4 | 139.0 | 196.2 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 43858 | 350.5 | 647.7 | 710.7 | 0 | 9 |  |
| unary | 1024 | 16 | tonic | 50866 | 286.0 | 743.9 | 2705.4 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 45638 | 5292.0 | 8831.0 | 9052.2 | 0 | 11 |  |
| unary | 1024 | 256 | tonic | 66904 | 3622.9 | 7168.0 | 8798.2 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 5832 | 159.7 | 244.1 | 343.8 | 0 | 11 |  |
| unary | 65536 | 1 | tonic | 4730 | 203.4 | 258.3 | 357.4 | 0 | 5 |  |
| unary | 65536 | 16 | grpc-compio | 10962 | 1457.2 | 2172.9 | 2267.1 | 0 | 12 |  |
| unary | 65536 | 16 | tonic | 15726 | 1012.2 | 1649.7 | 2177.0 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 12736 | 19710.0 | 32047.1 | 37683.2 | 0 | 34 |  |
| unary | 65536 | 256 | tonic | 15717 | 15646.7 | 25591.8 | 29343.7 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6322198 | 0.1 | 0.1 | 0.2 | 0 | 8 |  |
| server-stream | 0 | 1 | tonic | 9316881 | 0.1 | 0.1 | 0.1 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 10680854 | 0.1 | 0.2 | 0.4 | 0 | 20 |  |
| server-stream | 0 | 16 | tonic | 17324788 | 0.1 | 0.1 | 0.2 | 0 | 15 |  |
| server-stream | 0 | 256 | grpc-compio | 10055345 | 0.2 | 0.2 | 0.4 | 0 | 76 |  |
| server-stream | 0 | 256 | tonic | 17886476 | 0.1 | 0.1 | 0.2 | 0 | 40 |  |
| server-stream | 1024 | 1 | grpc-compio | 1316928 | 0.2 | 8.5 | 21.0 | 0 | 11 |  |
| server-stream | 1024 | 1 | tonic | 1294592 | 0.2 | 21.5 | 59.0 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1155425 | 0.4 | 255.6 | 308.5 | 0 | 21 |  |
| server-stream | 1024 | 16 | tonic | 1968460 | 0.2 | 216.4 | 1093.6 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 989278 | 0.4 | 5496.8 | 9150.5 | 0 | 80 |  |
| server-stream | 1024 | 256 | tonic | 1789989 | 0.2 | 2060.3 | 3776.5 | 0 | 59 |  |
| server-stream | 65536 | 1 | grpc-compio | 24604 | 36.0 | 63.6 | 84.8 | 0 | 12 |  |
| server-stream | 65536 | 1 | tonic | 26670 | 30.3 | 204.2 | 453.6 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 19144 | 714.2 | 1313.8 | 1402.9 | 0 | 20 |  |
| server-stream | 65536 | 16 | tonic | 38502 | 256.9 | 2492.4 | 3450.9 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 18871 | 13590.5 | 20578.3 | 22855.7 | 0 | 101 |  |
| server-stream | 65536 | 256 | tonic | 32786 | 7671.8 | 13410.3 | 15548.4 | 0 | 79 |  |
| ping-pong | 0 | 1 | grpc-compio | 21437 | 44.6 | 73.3 | 118.0 | 0 | 11 |  |
| ping-pong | 0 | 1 | tonic | 18821 | 51.0 | 76.8 | 90.3 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 231436 | 63.5 | 95.2 | 147.3 | 0 | 11 |  |
| ping-pong | 0 | 16 | tonic | 195234 | 82.0 | 142.2 | 211.5 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 639436 | 388.6 | 542.2 | 726.5 | 0 | 14 |  |
| ping-pong | 0 | 256 | tonic | 361384 | 714.2 | 1178.6 | 1446.9 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 20753 | 46.4 | 72.6 | 93.0 | 0 | 10 |  |
| ping-pong | 1024 | 1 | tonic | 17612 | 54.7 | 83.5 | 98.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 117314 | 136.2 | 182.4 | 319.2 | 0 | 13 |  |
| ping-pong | 1024 | 16 | tonic | 166022 | 96.8 | 177.3 | 272.1 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 65080 | 3596.3 | 5275.6 | 5730.3 | 0 | 15 |  |
| ping-pong | 1024 | 256 | tonic | 193330 | 1255.4 | 3080.2 | 4390.9 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 5209 | 180.4 | 247.9 | 336.9 | 0 | 11 |  |
| ping-pong | 65536 | 1 | tonic | 7810 | 126.5 | 165.5 | 192.3 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 9482 | 1507.3 | 2381.8 | 2486.3 | 0 | 11 |  |
| ping-pong | 65536 | 16 | tonic | 23471 | 694.8 | 1129.5 | 1362.9 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 8952 | 28213.2 | 46202.9 | 51085.3 | 0 | 41 |  |
| ping-pong | 65536 | 256 | tonic | 19918 | 12197.9 | 20234.2 | 24068.1 | 0 | 62 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-21 09:49 UTC, commit `b3e82a32`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's cores; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 7.63 5.24 2.67.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 11846 | 78 / 133 | 6269 | 157 / 212 | 1.88 | 3 of 3 |
| unary_qps | 137434 | 1836 / 4045 | 57530 | 4207 / 9879 | 2.39 | 3 of 3 |
| streaming_ping_pong | 21139 | 45 / 71 | 7714 | 128 / 172 | 2.74 | 3 of 3 |
| streaming_qps | 627120 | 397 / 885 | 109102 | 2233 / 5077 | 5.75 | 3 of 3 |
| unary_qps_1KiB | 79150 | 3054 / 7484 | 52528 | 4618 / 10642 | 1.53 | 3 of 3 |
| streaming_qps_64KiB | 14291 | 1058 / 2151 | 20551 | 747 / 1509 | 0.69 | 0 of 3 |
<!-- qps:end -->
