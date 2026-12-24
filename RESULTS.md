# Benchmark results

Written by `benches/run.sh` on 2026-12-24 09:26 UTC, commit `d3ecbaca`.

- CPUs: 4 (AuthenticAMD AMD EPYC 9V74 80-Core Processor), x86_64
- Kernel: Linux 7.0.0-1024-azure
- Memory: 15.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run ended: 3.18 2.67 1.27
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
| unary | 0 | 1 | 10991 | 11582 | 0.95 |
| unary | 0 | 16 | 62212 | 79914 | 0.78 |
| unary | 0 | 256 | 125355 | 112948 | 1.11 |
| unary | 1024 | 1 | 9044 | 10004 | 0.90 |
| unary | 1024 | 16 | 55916 | 61723 | 0.91 |
| unary | 1024 | 256 | 54795 | 78798 | 0.70 |
| unary | 65536 | 1 | 4853 | 4772 | 1.02 |
| unary | 65536 | 16 | 7848 | 15967 | 0.49 |
| unary | 65536 | 256 | 7936 | 17660 | 0.45 |
| server-stream | 0 | 1 | 6481068 | 9472502 | 0.68 |
| server-stream | 0 | 16 | 11398207 | 18427442 | 0.62 |
| server-stream | 0 | 256 | 9953348 | 18373928 | 0.54 |
| server-stream | 1024 | 1 | 1047772 | 965256 | 1.09 |
| server-stream | 1024 | 16 | 1718762 | 1672369 | 1.03 |
| server-stream | 1024 | 256 | 898642 | 1551050 | 0.58 |
| server-stream | 65536 | 1 | 22029 | 19934 | 1.11 |
| server-stream | 65536 | 16 | 25092 | 33136 | 0.76 |
| server-stream | 65536 | 256 | 14492 | 29897 | 0.48 |
| ping-pong | 0 | 1 | 23358 | 22257 | 1.05 |
| ping-pong | 0 | 16 | 226604 | 183416 | 1.24 |
| ping-pong | 0 | 256 | 705566 | 532638 | 1.32 |
| ping-pong | 1024 | 1 | 20202 | 21396 | 0.94 |
| ping-pong | 1024 | 16 | 118334 | 149348 | 0.79 |
| ping-pong | 1024 | 256 | 73800 | 173204 | 0.43 |
| ping-pong | 65536 | 1 | 4821 | 7366 | 0.65 |
| ping-pong | 65536 | 16 | 8052 | 24280 | 0.33 |
| ping-pong | 65536 | 256 | 12323 | 20824 | 0.59 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 10991 | 82.5 | 149.6 | 166.8 | 0 | 13 |  |
| unary | 0 | 1 | tonic | 11582 | 84.9 | 118.5 | 141.2 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 62212 | 238.1 | 329.5 | 379.4 | 0 | 13 |  |
| unary | 0 | 16 | tonic | 79914 | 192.3 | 345.1 | 540.7 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 125355 | 1902.6 | 3061.8 | 3620.9 | 0 | 17 |  |
| unary | 0 | 256 | tonic | 112948 | 2215.9 | 3907.6 | 4694.0 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 9044 | 93.2 | 165.4 | 177.2 | 0 | 13 |  |
| unary | 1024 | 1 | tonic | 10004 | 100.4 | 130.7 | 145.5 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 55916 | 279.0 | 397.8 | 544.3 | 0 | 13 |  |
| unary | 1024 | 16 | tonic | 61723 | 256.9 | 407.3 | 662.5 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 54795 | 4456.4 | 8478.7 | 12165.1 | 0 | 17 |  |
| unary | 1024 | 256 | tonic | 78798 | 3184.6 | 5316.6 | 6639.6 | 0 | 8 |  |
| unary | 65536 | 1 | grpc-compio | 4853 | 190.5 | 283.4 | 325.6 | 0 | 13 |  |
| unary | 65536 | 1 | tonic | 4772 | 204.9 | 255.7 | 290.8 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 7848 | 2013.2 | 2431.0 | 2654.2 | 0 | 15 |  |
| unary | 65536 | 16 | tonic | 15967 | 971.3 | 1986.6 | 2891.8 | 0 | 6 |  |
| unary | 65536 | 256 | grpc-compio | 7936 | 34766.8 | 49250.3 | 50757.6 | 0 | 34 |  |
| unary | 65536 | 256 | tonic | 17660 | 13926.4 | 22757.4 | 26787.8 | 0 | 15 |  |
| server-stream | 0 | 1 | grpc-compio | 6481068 | 0.1 | 0.1 | 0.2 | 0 | 13 |  |
| server-stream | 0 | 1 | tonic | 9472502 | 0.1 | 0.1 | 0.2 | 0 | 5 |  |
| server-stream | 0 | 16 | grpc-compio | 11398207 | 0.1 | 0.2 | 0.2 | 0 | 26 |  |
| server-stream | 0 | 16 | tonic | 18427442 | 0.1 | 0.1 | 0.1 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | 9953348 | 0.1 | 0.2 | 0.2 | 0 | 81 |  |
| server-stream | 0 | 256 | tonic | 18373928 | 0.1 | 0.1 | 0.1 | 0 | 42 |  |
| server-stream | 1024 | 1 | grpc-compio | 1047772 | 0.2 | 13.8 | 20.3 | 0 | 14 |  |
| server-stream | 1024 | 1 | tonic | 965256 | 0.1 | 23.6 | 54.7 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 1718762 | 0.3 | 171.4 | 222.7 | 0 | 26 |  |
| server-stream | 1024 | 16 | tonic | 1672369 | 0.2 | 136.1 | 601.6 | 0 | 21 |  |
| server-stream | 1024 | 256 | grpc-compio | 898642 | 0.3 | 6455.3 | 8986.6 | 0 | 84 |  |
| server-stream | 1024 | 256 | tonic | 1551050 | 0.2 | 2103.3 | 3967.0 | 0 | 59 |  |
| server-stream | 65536 | 1 | grpc-compio | 22029 | 40.9 | 92.9 | 115.5 | 0 | 13 |  |
| server-stream | 65536 | 1 | tonic | 19934 | 43.0 | 222.8 | 262.7 | 0 | 6 |  |
| server-stream | 65536 | 16 | grpc-compio | 25092 | 625.2 | 923.6 | 1599.5 | 0 | 24 |  |
| server-stream | 65536 | 16 | tonic | 33136 | 337.4 | 2881.5 | 3741.7 | 0 | 17 |  |
| server-stream | 65536 | 256 | grpc-compio | 14492 | 16375.8 | 24526.8 | 29769.7 | 0 | 105 |  |
| server-stream | 65536 | 256 | tonic | 29897 | 8359.9 | 14139.4 | 16908.3 | 0 | 81 |  |
| ping-pong | 0 | 1 | grpc-compio | 23358 | 37.7 | 67.6 | 79.9 | 0 | 12 |  |
| ping-pong | 0 | 1 | tonic | 22257 | 43.4 | 69.2 | 87.7 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 226604 | 67.6 | 99.5 | 118.1 | 0 | 13 |  |
| ping-pong | 0 | 16 | tonic | 183416 | 87.6 | 140.5 | 217.1 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 705566 | 345.3 | 481.8 | 686.1 | 0 | 17 |  |
| ping-pong | 0 | 256 | tonic | 532638 | 455.7 | 999.9 | 1522.7 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 20202 | 53.5 | 80.3 | 153.3 | 0 | 12 |  |
| ping-pong | 1024 | 1 | tonic | 21396 | 45.4 | 68.2 | 112.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 118334 | 130.4 | 197.4 | 503.6 | 0 | 14 |  |
| ping-pong | 1024 | 16 | tonic | 149348 | 109.1 | 242.4 | 525.8 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 73800 | 3065.9 | 5799.9 | 5910.5 | 0 | 19 |  |
| ping-pong | 1024 | 256 | tonic | 173204 | 1407.0 | 2789.4 | 4268.0 | 0 | 10 |  |
| ping-pong | 65536 | 1 | grpc-compio | 4821 | 187.9 | 265.2 | 280.3 | 0 | 13 |  |
| ping-pong | 65536 | 1 | tonic | 7366 | 131.5 | 177.2 | 208.6 | 0 | 4 |  |
| ping-pong | 65536 | 16 | grpc-compio | 8052 | 2014.2 | 2383.9 | 2918.4 | 0 | 15 |  |
| ping-pong | 65536 | 16 | tonic | 24280 | 667.1 | 1103.9 | 1673.2 | 0 | 8 |  |
| ping-pong | 65536 | 256 | grpc-compio | 12323 | 20742.1 | 22315.0 | 22478.8 | 0 | 48 |  |
| ping-pong | 65536 | 256 | tonic | 20824 | 11706.4 | 19169.3 | 22429.7 | 0 | 58 |  |

<!-- qps:start -->
## gRPC benchmark scenarios (C++'s qps driver)

Written by `benches/qps/run.sh` on 2026-12-24 09:30 UTC, commit `d3ecbaca`.
gRPC C++ v1.86.1's `qps_json_driver` runs each scenario of `benches/qps/scenarios.json` with
grpc-compio's worker (`qps-worker`) and with C++'s own `qps_worker` as the baseline, server and
client on one machine (4 CPUs, x86_64) over loopback. 3 rounds, each running every
scenario once per side with the order alternating, so load on the shared machine hits both alike;
the table gives medians over the rounds and the median of the per-round QPS ratio. C++'s worker
runs in Docker (host network) and both share the machine with other work, which may weigh more on
C++'s thread pools than on grpc-compio's slots; confirm on a quiet, dedicated machine before
quoting the ratios. Load average when the run ended: 8.53 5.78 2.90.

| Scenario | grpc-compio: QPS | p50 / p99 µs | cpp: QPS | p50 / p99 µs | grpc-compio / cpp QPS (paired median) | rounds grpc-compio faster |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | 10344 | 81 / 150 | 6627 | 148 / 190 | 1.56 | 3 of 3 |
| unary_qps | 147349 | 1673 / 3745 | 58373 | 4143 / 9868 | 2.52 | 3 of 3 |
| streaming_ping_pong | 24536 | 36 / 66 | 9883 | 98 / 140 | 2.48 | 3 of 3 |
| streaming_qps | 656223 | 374 / 899 | 100748 | 2400 / 5648 | 6.37 | 3 of 3 |
| unary_qps_1KiB | 70455 | 3280 / 8493 | 49302 | 4884 / 11730 | 1.40 | 3 of 3 |
| streaming_qps_64KiB | 15213 | 952 / 1874 | 22595 | 674 / 1410 | 0.67 | 0 of 3 |
<!-- qps:end -->
