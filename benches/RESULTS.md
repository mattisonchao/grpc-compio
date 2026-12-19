# Benchmark results

Written by `benches/run.sh` on 2026-12-19 01:49 UTC, commit `b1d805c`.

- CPUs: 18 (Apple), aarch64
- Kernel: Linux 6.18.64
- Memory: 35.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run ended: 30.41 35.22 35.56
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
| unary | 0 | 1 | 17351 | 16376 | 1.06 |
| unary | 0 | 16 | 164458 | 40994 | 4.01 |
| unary | 0 | 256 | 258651 | 30251 | 8.55 |
| unary | 1024 | 1 | 10275 | 13218 | 0.78 |
| unary | 1024 | 16 | 49588 | 25442 | 1.95 |
| unary | 1024 | 256 | 72732 | 20606 | 3.53 |
| unary | 65536 | 1 | 4771 | 6268 | 0.76 |
| unary | 65536 | 16 | 19121 | 6980 | 2.74 |
| unary | 65536 | 256 | 15360 | 7460 | 2.06 |
| server-stream | 0 | 1 | 922575 | 11872168 | 0.08 |
| server-stream | 0 | 16 | - | 34052221 | - |
| server-stream | 0 | 256 | - | 38076958 | - |
| server-stream | 1024 | 1 | 217586 | 1879456 | 0.12 |
| server-stream | 1024 | 16 | 308908 | 2687908 | 0.11 |
| server-stream | 1024 | 256 | 244652 | 1107026 | 0.22 |
| server-stream | 65536 | 1 | 13467 | 23536 | 0.57 |
| server-stream | 65536 | 16 | 43647 | 27323 | 1.60 |
| server-stream | 65536 | 256 | 52705 | 41467 | 1.27 |
| ping-pong | 0 | 1 | 39319 | 17150 | 2.29 |
| ping-pong | 0 | 16 | 328376 | 159348 | 2.06 |
| ping-pong | 0 | 256 | 792896 | 382288 | 2.07 |
| ping-pong | 1024 | 1 | 17283 | 15316 | 1.13 |
| ping-pong | 1024 | 16 | 150521 | 130687 | 1.15 |
| ping-pong | 1024 | 256 | 270012 | 260891 | 1.03 |
| ping-pong | 65536 | 1 | 6798 | 7148 | 0.95 |
| ping-pong | 65536 | 16 | 25375 | 71022 | 0.36 |
| ping-pong | 65536 | 256 | 34376 | 45497 | 0.76 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 17351 | 41.7 | 263.4 | 811.5 | 0 | 4 |  |
| unary | 0 | 1 | tonic | 16376 | 40.7 | 332.5 | 1718.3 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 164458 | 91.8 | 187.5 | 460.5 | 0 | 5 |  |
| unary | 0 | 16 | tonic | 40994 | 289.3 | 2123.8 | 5857.3 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 258651 | 595.5 | 6930.4 | 19824.6 | 0 | 8 |  |
| unary | 0 | 256 | tonic | 30251 | 6500.4 | 40632.3 | 95486.0 | 0 | 9 |  |
| unary | 1024 | 1 | grpc-compio | 10275 | 57.3 | 738.3 | 4329.5 | 0 | 4 |  |
| unary | 1024 | 1 | tonic | 13218 | 56.8 | 344.1 | 2738.2 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 49588 | 133.8 | 3756.0 | 23298.0 | 0 | 5 |  |
| unary | 1024 | 16 | tonic | 25442 | 396.3 | 5832.7 | 14573.6 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 72732 | 1709.1 | 24150.0 | 34570.2 | 0 | 8 |  |
| unary | 1024 | 256 | tonic | 20606 | 9822.2 | 46792.7 | 65110.0 | 0 | 11 |  |
| unary | 65536 | 1 | grpc-compio | 4771 | 153.2 | 1344.5 | 6393.9 | 0 | 4 |  |
| unary | 65536 | 1 | tonic | 6268 | 121.0 | 721.9 | 3995.6 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 19121 | 550.4 | 6131.7 | 22478.8 | 0 | 5 |  |
| unary | 65536 | 16 | tonic | 6980 | 1692.7 | 9830.4 | 19693.6 | 0 | 7 |  |
| unary | 65536 | 256 | grpc-compio | 15360 | 13787.1 | 52396.0 | 83886.1 | 0 | 23 |  |
| unary | 65536 | 256 | tonic | 7460 | 31326.2 | 76939.3 | 89587.7 | 0 | 28 |  |
| server-stream | 0 | 1 | grpc-compio | 922575 | 0.1 | 0.3 | 86.0 | 0 | 668 |  |
| server-stream | 0 | 1 | tonic | 11872168 | 0.0 | 0.1 | 0.4 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | - | - | - | - | - | - | server died: memory allocation of 8192 bytes failed |
| server-stream | 0 | 16 | tonic | 34052221 | 0.0 | 0.1 | 0.4 | 0 | 16 |  |
| server-stream | 0 | 256 | grpc-compio | - | - | - | - | - | - | server died: memory allocation of 8192 bytes failed |
| server-stream | 0 | 256 | tonic | 38076958 | 0.0 | 0.1 | 0.4 | 0 | 49 |  |
| server-stream | 1024 | 1 | grpc-compio | 217586 | 0.2 | 52.2 | 150.9 | 0 | 7 |  |
| server-stream | 1024 | 1 | tonic | 1879456 | 0.1 | 0.9 | 92.1 | 0 | 8 |  |
| server-stream | 1024 | 16 | grpc-compio | 308908 | 15.9 | 271.9 | 1835.0 | 0 | 55 |  |
| server-stream | 1024 | 16 | tonic | 2687908 | 0.1 | 20.6 | 1079.3 | 0 | 25 |  |
| server-stream | 1024 | 256 | grpc-compio | 244652 | 451.8 | 9625.6 | 23461.9 | 0 | 532 |  |
| server-stream | 1024 | 256 | tonic | 1107026 | 0.1 | 9412.6 | 25198.6 | 0 | 77 |  |
| server-stream | 65536 | 1 | grpc-compio | 13467 | 22.3 | 603.1 | 4317.2 | 0 | 5 |  |
| server-stream | 65536 | 1 | tonic | 23536 | 4.8 | 792.1 | 1441.8 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 43647 | 129.3 | 4022.3 | 9232.4 | 0 | 12 |  |
| server-stream | 65536 | 16 | tonic | 27323 | 5.1 | 10674.2 | 20758.5 | 0 | 15 |  |
| server-stream | 65536 | 256 | grpc-compio | 52705 | 3874.8 | 18874.4 | 26083.3 | 0 | 107 |  |
| server-stream | 65536 | 256 | tonic | 41467 | 4530.2 | 25526.3 | 38404.1 | 0 | 95 |  |
| ping-pong | 0 | 1 | grpc-compio | 39319 | 15.3 | 145.7 | 412.4 | 0 | 4 |  |
| ping-pong | 0 | 1 | tonic | 17150 | 48.7 | 211.3 | 670.7 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 328376 | 20.4 | 273.4 | 1503.2 | 0 | 4 |  |
| ping-pong | 0 | 16 | tonic | 159348 | 87.0 | 309.8 | 742.4 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 792896 | 299.0 | 731.1 | 2125.8 | 0 | 9 |  |
| ping-pong | 0 | 256 | tonic | 382288 | 475.6 | 4476.9 | 8904.7 | 0 | 8 |  |
| ping-pong | 1024 | 1 | grpc-compio | 17283 | 54.5 | 183.4 | 429.3 | 0 | 4 |  |
| ping-pong | 1024 | 1 | tonic | 15316 | 58.3 | 230.4 | 500.7 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 150521 | 72.7 | 557.1 | 3369.0 | 0 | 4 |  |
| ping-pong | 1024 | 16 | tonic | 130687 | 99.9 | 493.3 | 1573.9 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 270012 | 769.0 | 3631.1 | 7823.4 | 0 | 7 |  |
| ping-pong | 1024 | 256 | tonic | 260891 | 695.8 | 5275.6 | 10051.6 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 6798 | 136.8 | 322.3 | 1195.0 | 0 | 4 |  |
| ping-pong | 65536 | 1 | tonic | 7148 | 126.2 | 340.7 | 1515.5 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 25375 | 587.3 | 1821.7 | 6070.3 | 0 | 5 |  |
| ping-pong | 65536 | 16 | tonic | 71022 | 213.4 | 609.8 | 1209.3 | 0 | 10 |  |
| ping-pong | 65536 | 256 | grpc-compio | 34376 | 6443.0 | 18530.3 | 22560.8 | 0 | 23 |  |
| ping-pong | 65536 | 256 | tonic | 45497 | 5165.1 | 12156.9 | 18628.6 | 0 | 67 |  |
