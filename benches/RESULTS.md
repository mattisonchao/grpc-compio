# Benchmark results

Written by `benches/run.sh` on 2026-12-19 01:44 UTC, commit `e15e5ef`.

- CPUs: 18 (Apple), aarch64
- Kernel: Linux 6.18.64
- Memory: 35.6 GiB
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Load average when the run ended: 41.07 41.20 36.98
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
| unary | 0 | 1 | 10727 | 8548 | 1.25 |
| unary | 0 | 16 | 125385 | 42010 | 2.98 |
| unary | 0 | 256 | 269320 | 56423 | 4.77 |
| unary | 1024 | 1 | 14143 | 11091 | 1.28 |
| unary | 1024 | 16 | 57056 | 41718 | 1.37 |
| unary | 1024 | 256 | 222083 | 109679 | 2.02 |
| unary | 65536 | 1 | 5868 | 5881 | 1.00 |
| unary | 65536 | 16 | 18569 | 10851 | 1.71 |
| unary | 65536 | 256 | 18420 | 18577 | 0.99 |
| server-stream | 0 | 1 | 2211113 | 10648193 | 0.21 |
| server-stream | 0 | 16 | - | 39873108 | - |
| server-stream | 0 | 256 | - | 33245399 | - |
| server-stream | 1024 | 1 | 175820 | 1577057 | 0.11 |
| server-stream | 1024 | 16 | 259675 | 757367 | 0.34 |
| server-stream | 1024 | 256 | 187227 | 1685827 | 0.11 |
| server-stream | 65536 | 1 | 20506 | 23096 | 0.89 |
| server-stream | 65536 | 16 | 70045 | 107206 | 0.65 |
| server-stream | 65536 | 256 | 69654 | 27456 | 2.54 |
| ping-pong | 0 | 1 | 51384 | 27767 | 1.85 |
| ping-pong | 0 | 16 | 257392 | 138284 | 1.86 |
| ping-pong | 0 | 256 | 1006479 | 570701 | 1.76 |
| ping-pong | 1024 | 1 | 27375 | 15399 | 1.78 |
| ping-pong | 1024 | 16 | 176006 | 95786 | 1.84 |
| ping-pong | 1024 | 256 | 210042 | 63147 | 3.33 |
| ping-pong | 65536 | 1 | 6265 | 7493 | 0.84 |
| ping-pong | 65536 | 16 | 31847 | 14044 | 2.27 |
| ping-pong | 65536 | 256 | 22491 | 6311 | 3.56 |

## Latency and server memory

| RPC | Size (B) | Concurrency | Framework | QPS | p50 µs | p99 µs | p999 µs | Errors | Server peak RSS (MiB) | Note |
|---|--:|--:|---|--:|--:|--:|--:|--:|--:|---|
| unary | 0 | 1 | grpc-compio | 10727 | 82.3 | 314.9 | 672.8 | 0 | 4 |  |
| unary | 0 | 1 | tonic | 8548 | 107.5 | 328.4 | 621.6 | 0 | 4 |  |
| unary | 0 | 16 | grpc-compio | 125385 | 100.4 | 462.6 | 1560.6 | 0 | 4 |  |
| unary | 0 | 16 | tonic | 42010 | 272.9 | 2252.8 | 6983.7 | 0 | 5 |  |
| unary | 0 | 256 | grpc-compio | 269320 | 682.0 | 5070.8 | 19234.8 | 0 | 8 |  |
| unary | 0 | 256 | tonic | 56423 | 3928.1 | 14204.9 | 27295.7 | 0 | 8 |  |
| unary | 1024 | 1 | grpc-compio | 14143 | 52.2 | 279.6 | 1217.5 | 0 | 4 |  |
| unary | 1024 | 1 | tonic | 11091 | 69.9 | 379.9 | 946.7 | 0 | 4 |  |
| unary | 1024 | 16 | grpc-compio | 57056 | 217.9 | 1371.1 | 4358.1 | 0 | 4 |  |
| unary | 1024 | 16 | tonic | 41718 | 266.5 | 2199.6 | 5103.6 | 0 | 5 |  |
| unary | 1024 | 256 | grpc-compio | 222083 | 1089.5 | 2183.2 | 4780.0 | 0 | 6 |  |
| unary | 1024 | 256 | tonic | 109679 | 2076.7 | 6660.1 | 12681.2 | 0 | 10 |  |
| unary | 65536 | 1 | grpc-compio | 5868 | 153.1 | 408.1 | 1378.3 | 0 | 4 |  |
| unary | 65536 | 1 | tonic | 5881 | 132.7 | 650.2 | 3756.0 | 0 | 4 |  |
| unary | 65536 | 16 | grpc-compio | 18569 | 616.4 | 4288.5 | 7422.0 | 0 | 5 |  |
| unary | 65536 | 16 | tonic | 10851 | 1233.9 | 5820.4 | 8994.8 | 0 | 9 |  |
| unary | 65536 | 256 | grpc-compio | 18420 | 11460.6 | 33751.0 | 44957.7 | 0 | 26 |  |
| unary | 65536 | 256 | tonic | 18577 | 11460.6 | 57081.9 | 86966.3 | 0 | 19 |  |
| server-stream | 0 | 1 | grpc-compio | 2211113 | 0.1 | 0.2 | 61.2 | 0 | 668 |  |
| server-stream | 0 | 1 | tonic | 10648193 | 0.0 | 0.1 | 0.4 | 0 | 6 |  |
| server-stream | 0 | 16 | grpc-compio | - | - | - | - | - | - | server died: memory allocation of memory allocation of 8192 bytes failed |
| server-stream | 0 | 16 | tonic | 39873108 | 0.0 | 0.1 | 0.4 | 0 | 14 |  |
| server-stream | 0 | 256 | grpc-compio | - | - | - | - | - | - | server died: memory allocation of 8192 bytes failed |
| server-stream | 0 | 256 | tonic | 33245399 | 0.0 | 0.1 | 0.4 | 0 | 56 |  |
| server-stream | 1024 | 1 | grpc-compio | 175820 | 0.2 | 57.3 | 348.9 | 0 | 7 |  |
| server-stream | 1024 | 1 | tonic | 1577057 | 0.1 | 1.0 | 99.6 | 0 | 6 |  |
| server-stream | 1024 | 16 | grpc-compio | 259675 | 20.6 | 576.0 | 5341.2 | 0 | 55 |  |
| server-stream | 1024 | 16 | tonic | 757367 | 0.1 | 1.7 | 8052.7 | 0 | 20 |  |
| server-stream | 1024 | 256 | grpc-compio | 187227 | 962.0 | 9994.2 | 24018.9 | 0 | 532 |  |
| server-stream | 1024 | 256 | tonic | 1685827 | 0.1 | 4411.4 | 17973.2 | 0 | 84 |  |
| server-stream | 65536 | 1 | grpc-compio | 20506 | 25.5 | 360.7 | 1355.8 | 0 | 4 |  |
| server-stream | 65536 | 1 | tonic | 23096 | 4.6 | 812.5 | 1932.3 | 0 | 5 |  |
| server-stream | 65536 | 16 | grpc-compio | 70045 | 114.7 | 1857.5 | 7073.8 | 0 | 14 |  |
| server-stream | 65536 | 16 | tonic | 107206 | 15.0 | 1497.1 | 3665.9 | 0 | 19 |  |
| server-stream | 65536 | 256 | grpc-compio | 69654 | 1701.9 | 10895.4 | 12902.4 | 0 | 108 |  |
| server-stream | 65536 | 256 | tonic | 27456 | 7655.4 | 35455.0 | 49905.7 | 0 | 99 |  |
| ping-pong | 0 | 1 | grpc-compio | 51384 | 12.3 | 110.0 | 524.8 | 0 | 4 |  |
| ping-pong | 0 | 1 | tonic | 27767 | 22.0 | 172.2 | 892.9 | 0 | 4 |  |
| ping-pong | 0 | 16 | grpc-compio | 257392 | 37.5 | 298.0 | 1371.1 | 0 | 4 |  |
| ping-pong | 0 | 16 | tonic | 138284 | 90.9 | 519.2 | 2324.5 | 0 | 5 |  |
| ping-pong | 0 | 256 | grpc-compio | 1006479 | 225.8 | 755.2 | 2895.9 | 0 | 6 |  |
| ping-pong | 0 | 256 | tonic | 570701 | 386.3 | 1705.0 | 5247.0 | 0 | 9 |  |
| ping-pong | 1024 | 1 | grpc-compio | 27375 | 16.4 | 170.8 | 460.0 | 0 | 4 |  |
| ping-pong | 1024 | 1 | tonic | 15399 | 57.6 | 211.3 | 923.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | grpc-compio | 176006 | 68.2 | 392.4 | 1477.6 | 0 | 4 |  |
| ping-pong | 1024 | 16 | tonic | 95786 | 141.6 | 684.5 | 2408.4 | 0 | 5 |  |
| ping-pong | 1024 | 256 | grpc-compio | 210042 | 939.5 | 5296.1 | 11313.2 | 0 | 7 |  |
| ping-pong | 1024 | 256 | tonic | 63147 | 3256.3 | 16826.4 | 45645.8 | 0 | 9 |  |
| ping-pong | 65536 | 1 | grpc-compio | 6265 | 128.1 | 614.9 | 2261.0 | 0 | 4 |  |
| ping-pong | 65536 | 1 | tonic | 7493 | 115.3 | 407.0 | 1409.0 | 0 | 5 |  |
| ping-pong | 65536 | 16 | grpc-compio | 31847 | 283.6 | 1418.2 | 3102.7 | 0 | 5 |  |
| ping-pong | 65536 | 16 | tonic | 14044 | 1037.3 | 4493.3 | 8052.7 | 0 | 10 |  |
| ping-pong | 65536 | 256 | grpc-compio | 22491 | 9773.1 | 32473.1 | 37388.3 | 0 | 25 |  |
| ping-pong | 65536 | 256 | tonic | 6311 | 37978.1 | 84148.2 | 94961.7 | 0 | 63 |  |
