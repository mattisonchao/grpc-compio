# Benchmark results

Written by `benches/run.sh` on 2027-01-01 10:16 UTC, commit `a7283b76`.

- CPUs: 4 (GenuineIntel INTEL(R) XEON(R) PLATINUM 8573C), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.101.0 (4fe83d837 2026-12-22)
- Load average when the run ended: 3.10 1.77 0.73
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
| unary | 0 | 1 | 13292 | 11688 | 1.14 |
| unary | 0 | 16 | 67376 | 73736 | 0.91 |
| unary | 0 | 256 | 85304 | 90758 | 0.94 |
| unary | 1024 | 1 | 12038 | 10548 | 1.14 |
| unary | 1024 | 16 | 62154 | 57344 | 1.08 |
| unary | 1024 | 256 | 41342 | 82255 | 0.50 |
| unary | 65536 | 1 | 5078 | 4992 | 1.02 |
| unary | 65536 | 16 | 10524 | 15105 | 0.70 |
| unary | 65536 | 256 | 13458 | 15007 | 0.90 |
| server-stream | 0 | 1 | 6313082 | 8628746 | 0.73 |
| server-stream | 0 | 16 | 10824045 | 17814176 | 0.61 |
| server-stream | 0 | 256 | 8301658 | 17876910 | 0.46 |
| server-stream | 1024 | 1 | 1340549 | 1305008 | 1.03 |
| server-stream | 1024 | 16 | 923202 | 2038146 | 0.45 |
| server-stream | 1024 | 256 | 1752829 | 1853834 | 0.95 |
| server-stream | 65536 | 1 | 26488 | 26506 | 1.00 |
| server-stream | 65536 | 16 | 32384 | 39112 | 0.83 |
| server-stream | 65536 | 256 | 28196 | 31838 | 0.89 |
| ping-pong | 0 | 1 | 21630 | 17792 | 1.22 |
| ping-pong | 0 | 16 | 205731 | 204407 | 1.01 |
| ping-pong | 0 | 256 | 613568 | 346076 | 1.77 |
| ping-pong | 1024 | 1 | 20852 | 18237 | 1.14 |
| ping-pong | 1024 | 16 | 72952 | 167518 | 0.44 |
| ping-pong | 1024 | 256 | 129684 | 208243 | 0.62 |
| ping-pong | 65536 | 1 | 5803 | 7912 | 0.73 |
| ping-pong | 65536 | 16 | 13888 | 23901 | 0.58 |
| ping-pong | 65536 | 256 | 13248 | 19153 | 0.69 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 13292 | 68.2 | 117.2 | 207.2 | 0 | 12 |  |
| unary | 0 | 1 | tonic | 11688 | 82.6 | 122.8 | 174.1 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 67376 | 240.4 | 303.9 | 438.8 | 0 | 12 |  |
| unary | 0 | 16 | tonic | 73736 | 209.2 | 413.7 | 533.0 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 85304 | 3010.6 | 3213.3 | 3399.7 | 0 | 14 |  |
| unary | 0 | 256 | tonic | 90758 | 2582.5 | 6254.6 | 7721.0 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 12038 | 80.4 | 116.4 | 160.0 | 0 | 12 |  |
| unary | 1024 | 1 | tonic | 10548 | 92.1 | 136.6 | 186.5 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 62154 | 249.6 | 400.1 | 742.9 | 0 | 14 |  |
| unary | 1024 | 16 | tonic | 57344 | 265.0 | 472.1 | 697.9 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 41342 | 5935.1 | 7819.3 | 7913.5 | 0 | 15 |  |
| unary | 1024 | 256 | tonic | 82255 | 3047.4 | 5193.7 | 7766.0 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 5078 | 178.8 | 263.9 | 341.8 | 0 | 13 |  |
| unary | 65536 | 1 | tonic | 4992 | 192.6 | 247.6 | 323.3 | 0 | 5 |  |
| unary | 65536 | 16 | grpc-compio | 10524 | 1386.5 | 2678.8 | 3448.8 | 0 | 16 |  |
| unary | 65536 | 16 | tonic | 15105 | 1063.9 | 1634.3 | 1863.7 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 13458 | 19890.2 | 23298.0 | 24428.5 | 0 | 35 |  |
| unary | 65536 | 256 | tonic | 15007 | 16408.6 | 26525.7 | 30081.0 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6313082 | 0.1 | 0.1 | 0.2 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 8628746 | 0.1 | 0.1 | 1.7 | 0 | 5 |  |
| server-stream | 0 | 16 | grpc-compio | 10824045 | 0.1 | 0.2 | 0.3 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 17814176 | 0.1 | 0.1 | 0.1 | 0 | 15 |  |
| server-stream | 0 | 256 | grpc-compio | 8301658 | 0.1 | 0.2 | 0.4 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 17876910 | 0.1 | 0.1 | 0.1 | 0 | 45 |  |
| server-stream | 1024 | 1 | grpc-compio | 1340549 | 0.2 | 8.9 | 21.0 | 0 | 12 |  |
| server-stream | 1024 | 1 | tonic | 1305008 | 0.1 | 21.0 | 57.9 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 923202 | 0.3 | 334.8 | 428.8 | 0 | 25 |  |
| server-stream | 1024 | 16 | tonic | 2038146 | 0.2 | 235.4 | 752.6 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 1752829 | 0.3 | 2996.2 | 3995.6 | 0 | 89 |  |
| server-stream | 1024 | 256 | tonic | 1853834 | 0.2 | 2067.5 | 4231.2 | 0 | 59 |  |
| server-stream | 65536 | 1 | grpc-compio | 26488 | 30.9 | 88.7 | 108.4 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 26506 | 31.2 | 210.9 | 499.2 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 32384 | 483.3 | 662.0 | 825.9 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 39112 | 245.5 | 2476.0 | 3317.8 | 0 | 18 |  |
| server-stream | 65536 | 256 | grpc-compio | 28196 | 8978.4 | 11821.1 | 13467.6 | 0 | 105 |  |
| server-stream | 65536 | 256 | tonic | 31838 | 7880.7 | 13754.4 | 16318.5 | 0 | 79 |  |
| ping-pong | 0 | 1 | grpc-compio | 21630 | 44.5 | 69.2 | 92.9 | 0 | 13 |  |
| ping-pong | 0 | 1 | tonic | 17792 | 54.4 | 81.6 | 94.8 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 205731 | 77.8 | 111.6 | 138.9 | 0 | 13 |  |
| ping-pong | 0 | 16 | tonic | 204407 | 78.2 | 136.3 | 195.2 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 613568 | 389.9 | 539.1 | 699.9 | 0 | 17 |  |
| ping-pong | 0 | 256 | tonic | 346076 | 742.9 | 1214.5 | 1813.5 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 20852 | 45.7 | 72.4 | 96.4 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 18237 | 52.7 | 80.0 | 94.0 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 72952 | 207.5 | 318.0 | 360.4 | 0 | 13 |  |
| ping-pong | 1024 | 16 | tonic | 167518 | 96.6 | 160.8 | 258.7 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 129684 | 1984.5 | 2412.5 | 2834.4 | 0 | 19 |  |
| ping-pong | 1024 | 256 | tonic | 208243 | 1207.3 | 1901.6 | 2863.1 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 5803 | 160.3 | 289.0 | 331.8 | 0 | 12 |  |
| ping-pong | 65536 | 1 | tonic | 7912 | 125.6 | 166.1 | 186.9 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 13888 | 1147.9 | 1297.4 | 1531.9 | 0 | 16 |  |
| ping-pong | 65536 | 16 | tonic | 23901 | 676.9 | 1131.5 | 1644.5 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 13248 | 18808.8 | 23216.1 | 24084.5 | 0 | 47 |  |
| ping-pong | 65536 | 256 | tonic | 19153 | 12787.7 | 21119.0 | 24576.0 | 0 | 60 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2027-01-01 10:21 UTC, commit `a7283b76`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 9.27 5.43 2.48.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 13691 | 67 / 112 | 6402 | 153 / 206 | 2.14 | 3 of 3 |
| unary_qps | 139819 | 1745 / 4307 | 59961 | 4051 / 9467 | 2.33 | 3 of 3 |
| streaming_ping_pong | 21298 | 44 / 73 | 7936 | 125 / 168 | 2.72 | 3 of 3 |
| streaming_qps | 646342 | 380 / 803 | 111701 | 2180 / 4974 | 5.75 | 3 of 3 |
| unary_qps_1KiB | 81284 | 2979 / 6869 | 55051 | 4416 / 10121 | 1.47 | 3 of 3 |
| streaming_qps_64KiB | 16569 | 914 / 1773 | 20504 | 747 / 1546 | 0.81 | 0 of 3 |
<!-- qps:end -->
