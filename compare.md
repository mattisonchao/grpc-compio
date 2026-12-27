Paired rounds on one machine; flagged when the median head/base ratio is past the threshold (throughput -10%, p99 +25%) and a one-sided sign test over the rounds gives p <= 0.05.

| Workload | Rounds | Base QPS | Head QPS | QPS head/base | p99 head/base | Verdict |
|---|--:|--:|--:|--:|--:|---|
| ping-pong 1024 B c16 | 8 | 111893 | 117115 | 0.972 (p=0.363) | 0.978 (p=0.855) | ok |
| server-stream 1024 B c16 | 8 | 1503378 | 1226004 | 1.005 (p=0.637) | 0.993 (p=0.637) | ok |
| unary 0 B c16 | 8 | 61074 | 60600 | 0.988 (p=0.363) | 1.004 (p=0.363) | ok |
| unary 1024 B c256 | 8 | 52037 | 51135 | 1.006 (p=0.637) | 0.963 (p=0.855) | ok |
| unary 65536 B c16 | 8 | 11018 | 9563 | 0.983 (p=0.637) | 1.096 (p=0.637) | ok |
| unary/h3 1024 B c16 | 8 | 38185 | 39354 | 1.069 (p=0.965) | 0.922 (p=0.855) | ok |
| unary/hop 0 B c256 | 8 | 109692 | 112089 | 1.012 (p=0.855) | 1.002 (p=0.637) | ok |
| unary/steer 0 B c256 | 8 | 129499 | 131234 | 1.014 (p=0.855) | 0.995 (p=0.855) | ok |
