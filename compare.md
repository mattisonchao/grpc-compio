Paired rounds on one machine; flagged when the median head/base ratio is past the threshold (throughput -10%, p99 +25%) and a one-sided sign test over the rounds gives p <= 0.05.

| Workload | Rounds | Base QPS | Head QPS | QPS head/base | p99 head/base | Verdict |
|---|--:|--:|--:|--:|--:|---|
| ping-pong 1024 B c16 | 8 | 74610 | 101086 | 1.348 (p=0.855) | 0.710 (p=0.965) | ok |
| server-stream 1024 B c16 | 8 | 1692402 | 1734805 | 1.039 (p=0.637) | 0.980 (p=0.637) | ok |
| unary 0 B c16 | 8 | 63066 | 65570 | 1.033 (p=0.965) | 0.962 (p=0.965) | ok |
| unary 1024 B c256 | 8 | 51087 | 55576 | 1.050 (p=0.855) | 0.865 (p=0.855) | ok |
| unary 65536 B c16 | 8 | 13007 | 8298 | 0.697 (p=0.035) | 1.447 (p=0.035) | regressed |
| unary/h3 1024 B c16 | 8 | 37234 | 38966 | 1.033 (p=0.637) | 0.848 (p=0.855) | ok |
| unary/hop 0 B c256 | 8 | 87656 | 79443 | 0.903 (p=0.145) | 1.054 (p=0.145) | ok |
| unary/steer 0 B c256 | 8 | 115298 | 119120 | 1.029 (p=1.000) | 0.960 (p=1.000) | ok |
