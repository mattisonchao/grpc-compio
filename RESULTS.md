# Benchmark results

Written by `benches/run.sh` on 2026-12-31 09:55 UTC, commit `a7283b76`.

- CPUs: 4 (GenuineIntel INTEL(R) XEON(R) PLATINUM 8573C), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.15 1.93 0.81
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
| unary | 0 | 1 | 13608 | 11819 | 1.15 |
| unary | 0 | 16 | 65368 | 71255 | 0.92 |
| unary | 0 | 256 | 97380 | 70760 | 1.38 |
| unary | 1024 | 1 | 12394 | 10951 | 1.13 |
| unary | 1024 | 16 | 44151 | 72646 | 0.61 |
| unary | 1024 | 256 | 65308 | 66058 | 0.99 |
| unary | 65536 | 1 | 5170 | 4930 | 1.05 |
| unary | 65536 | 16 | 8752 | 14250 | 0.61 |
| unary | 65536 | 256 | 9088 | 15442 | 0.59 |
| server-stream | 0 | 1 | 6330866 | 9361528 | 0.68 |
| server-stream | 0 | 16 | 10969128 | 17843476 | 0.61 |
| server-stream | 0 | 256 | 8686478 | 17923239 | 0.48 |
| server-stream | 1024 | 1 | 1385568 | 1339392 | 1.03 |
| server-stream | 1024 | 16 | 932912 | 2026920 | 0.46 |
| server-stream | 1024 | 256 | 1913682 | 1857506 | 1.03 |
| server-stream | 65536 | 1 | 25620 | 26350 | 0.97 |
| server-stream | 65536 | 16 | 28776 | 39934 | 0.72 |
| server-stream | 65536 | 256 | 16443 | 33464 | 0.49 |
| ping-pong | 0 | 1 | 21413 | 18486 | 1.16 |
| ping-pong | 0 | 16 | 193348 | 210643 | 0.92 |
| ping-pong | 0 | 256 | 625984 | 364732 | 1.72 |
| ping-pong | 1024 | 1 | 21416 | 18006 | 1.19 |
| ping-pong | 1024 | 16 | 73292 | 179737 | 0.41 |
| ping-pong | 1024 | 256 | 72212 | 206700 | 0.35 |
| ping-pong | 65536 | 1 | 5674 | 8314 | 0.68 |
| ping-pong | 65536 | 16 | 8683 | 23928 | 0.36 |
| ping-pong | 65536 | 256 | 8700 | 19837 | 0.44 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 13608 | 67.7 | 111.8 | 175.2 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 11819 | 82.0 | 118.6 | 168.3 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 65368 | 245.9 | 318.0 | 486.9 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 71255 | 213.6 | 423.9 | 513.5 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 97380 | 2650.1 | 3416.1 | 3498.0 | 0 | 16 |  |
| unary | 0 | 256 | tonic | 70760 | 3598.3 | 6230.0 | 7450.6 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 12394 | 80.7 | 107.7 | 139.8 | 0 | 12 |  |
| unary | 1024 | 1 | tonic | 10951 | 88.1 | 132.0 | 178.3 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 44151 | 348.2 | 618.0 | 693.2 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 72646 | 216.1 | 337.7 | 562.2 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 65308 | 4063.2 | 4837.4 | 6262.8 | 0 | 17 |  |
| unary | 1024 | 256 | tonic | 66058 | 3649.5 | 7684.1 | 9412.6 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 5170 | 175.6 | 253.4 | 314.6 | 0 | 12 |  |
| unary | 65536 | 1 | tonic | 4930 | 194.7 | 240.8 | 325.6 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 8752 | 1815.6 | 2306.0 | 2447.4 | 0 | 14 |  |
| unary | 65536 | 16 | tonic | 14250 | 1103.9 | 2330.6 | 3100.7 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 9088 | 27263.0 | 33882.1 | 34046.0 | 0 | 37 |  |
| unary | 65536 | 256 | tonic | 15442 | 15851.5 | 26181.6 | 29081.6 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6330866 | 0.1 | 0.1 | 0.2 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 9361528 | 0.1 | 0.1 | 0.1 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | 10969128 | 0.1 | 0.2 | 0.4 | 0 | 25 |  |
| server-stream | 0 | 16 | tonic | 17843476 | 0.1 | 0.1 | 0.2 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | 8686478 | 0.1 | 0.2 | 0.3 | 0 | 80 |  |
| server-stream | 0 | 256 | tonic | 17923239 | 0.1 | 0.1 | 0.2 | 0 | 44 |  |
| server-stream | 1024 | 1 | grpc-compio | 1385568 | 0.2 | 11.2 | 24.7 | 0 | 12 |  |
| server-stream | 1024 | 1 | tonic | 1339392 | 0.1 | 21.0 | 56.5 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 932912 | 0.3 | 331.8 | 432.1 | 0 | 24 |  |
| server-stream | 1024 | 16 | tonic | 2026920 | 0.2 | 231.8 | 916.0 | 0 | 20 |  |
| server-stream | 1024 | 256 | grpc-compio | 1913682 | 0.3 | 2631.7 | 3399.7 | 0 | 84 |  |
| server-stream | 1024 | 256 | tonic | 1857506 | 0.2 | 2119.7 | 4259.8 | 0 | 58 |  |
| server-stream | 65536 | 1 | grpc-compio | 25620 | 32.2 | 88.3 | 99.1 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 26350 | 29.3 | 215.7 | 281.3 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 28776 | 543.2 | 779.8 | 1467.4 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 39934 | 234.9 | 2433.0 | 3352.6 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 16443 | 14843.9 | 23003.1 | 25296.9 | 0 | 104 |  |
| server-stream | 65536 | 256 | tonic | 33464 | 7508.0 | 12877.8 | 15114.2 | 0 | 81 |  |
| ping-pong | 0 | 1 | grpc-compio | 21413 | 44.8 | 69.6 | 98.3 | 0 | 12 |  |
| ping-pong | 0 | 1 | tonic | 18486 | 51.9 | 77.3 | 91.9 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 193348 | 82.8 | 114.9 | 167.9 | 0 | 12 |  |
| ping-pong | 0 | 16 | tonic | 210643 | 75.8 | 131.2 | 205.3 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 625984 | 382.5 | 611.8 | 717.3 | 0 | 17 |  |
| ping-pong | 0 | 256 | tonic | 364732 | 707.1 | 1172.5 | 1494.0 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 21416 | 45.2 | 68.0 | 94.2 | 0 | 13 |  |
| ping-pong | 1024 | 1 | tonic | 18006 | 53.2 | 81.4 | 94.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 73292 | 208.5 | 324.1 | 346.4 | 0 | 13 |  |
| ping-pong | 1024 | 16 | tonic | 179737 | 90.8 | 150.7 | 248.8 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 72212 | 3430.4 | 5156.9 | 5505.0 | 0 | 17 |  |
| ping-pong | 1024 | 256 | tonic | 206700 | 1223.7 | 1894.4 | 3387.4 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 5674 | 167.8 | 224.1 | 299.5 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 8314 | 118.6 | 158.3 | 180.9 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 8683 | 1873.9 | 2103.3 | 2541.6 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 23928 | 674.8 | 1151.0 | 1794.0 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 8700 | 29114.4 | 34242.6 | 34308.1 | 0 | 46 |  |
| ping-pong | 65536 | 256 | tonic | 19837 | 12263.4 | 20267.0 | 23707.6 | 0 | 60 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-31 09:59 UTC, commit `a7283b76`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.14 5.06 2.37.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 13363 | 71 / 113 | 6410 | 153 / 204 | 2.08 | 3 of 3 |
| unary_qps | 139736 | 1691 / 4442 | 59043 | 4105 / 9569 | 2.36 | 3 of 3 |
| streaming_ping_pong | 21136 | 45 / 72 | 7992 | 124 / 164 | 2.64 | 3 of 3 |
| streaming_qps | 638520 | 383 / 901 | 111084 | 2193 / 5006 | 5.75 | 3 of 3 |
| unary_qps_1KiB | 81027 | 3014 / 6648 | 53413 | 4549 / 10353 | 1.52 | 3 of 3 |
| streaming_qps_64KiB | 16359 | 934 / 1769 | 20543 | 745 / 1516 | 0.79 | 0 of 3 |
<!-- qps:end -->
