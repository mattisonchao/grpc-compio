# gRPC benchmark scenarios

Written by `benches/qps/run.sh` on 2026-12-19 08:00 UTC, commit `5b54650`,
with gRPC C++ v1.86.1's `qps_json_driver`; scenarios in `benches/qps/scenarios.json`.
Workers on one machine (18 CPUs, aarch64), over loopback; load average
48.58 43.23 32.17 when the run ended. Latency in µs.
The machine was shared and heavily loaded during this run, so these numbers show the
harness working in every pairing; they are not a fair comparison. Compare within one
run on a quiet machine.

| Scenario | Server | Client | QPS | p50 | p99 | Server queries/CPU-s |
| --- | --- | --- | --- | --- | --- | --- |
| unary_ping_pong | compio | compio | 11470 | 70.7821 | 297.185 | 48600 |
| unary_qps | compio | compio | 236240 | 804.939 | 5132.43 | 200123 |
| streaming_ping_pong | compio | compio | 18748 | 26.9845 | 289.761 | 75255 |
| streaming_qps | compio | compio | 552847 | 286.584 | 2721.22 | 614303 |
| unary_qps_1KiB | compio | compio | 92664 | 2186.92 | 11447.2 | 82265 |
| streaming_qps_64KiB | compio | compio | 15658 | 821.866 | 5018.46 | 14135 |
| unary_ping_pong | cpp | cpp | 6138 | 82.1797 | 1818.58 | 20126 |
| unary_qps | cpp | cpp | 69132 | 3308.93 | 10751.9 | 49484 |
| streaming_ping_pong | cpp | cpp | 5297 | 173.85 | 524.641 | 19487 |
| streaming_qps | cpp | cpp | 120497 | 1836.66 | 6683.59 | 83430 |
| unary_qps_1KiB | cpp | cpp | 81001 | 2688.87 | 9781.21 | 46176 |
| streaming_qps_64KiB | cpp | cpp | 11284 | 1094.15 | 5737.67 | 20331 |
| unary_ping_pong | cpp | compio | 14750 | 42.2926 | 439.987 | 31529 |
| unary_qps | cpp | compio | 38433 | 5264.46 | 28420.2 | 46533 |
| streaming_ping_pong | cpp | compio | 19225 | 32.8417 | 396.286 | 42242 |
| streaming_qps | cpp | compio | 62421 | 3136.59 | 16975.3 | 77766 |
| unary_qps_1KiB | cpp | compio | 12074 | 19198.7 | 78487.4 | 17295 |
| streaming_qps_64KiB | cpp | compio | 7425 | 1639.7 | 11477.4 | 15037 |
| unary_ping_pong | compio | cpp | 8710 | 60.1459 | 1448.3 | 42297 |
| unary_qps | compio | cpp | 37923 | 5536.14 | 25451.2 | 142316 |
| streaming_ping_pong | compio | cpp | 16805 | 32.927 | 401.378 | 77838 |
| streaming_qps | compio | cpp | 131535 | 1509.57 | 7881.52 | 265180 |
| unary_qps_1KiB | compio | cpp | 41117 | 4837.01 | 24888.7 | 74533 |
| streaming_qps_64KiB | compio | cpp | 7709 | 1580.35 | 9131.29 | 16761 |
