# Reproducing the cluster experiments

From the repository root, build the cluster and the measurement helper in release mode. Run on an idle machine with Python 3, redis-benchmark and base R installed. The runtime tests manage their own child processes on six consecutive free loopback ports. Pass a different base port if necessary. Addresses are part of virtual-node placement, so changing them can change which keys move.

```sh
cargo build --release --locked --bins --example ring_metrics
python3 experiments/run.py --base-port 24360 --repeats 3
Rscript experiments/plot.R
```

The balance and movement experiment hashes 100,000 distinct keys named `sample:0` through `sample:99999`, using exactly the same seed-0 xxh3 and production ring lookup as the router. The four initial node IDs are 127.0.0.1:7001 through :7004. Each layout uses 1, 10, 100 or 1,000 virtual nodes per physical node. A join adds :7005 and a leave removes :7004, independently from the same starting ring. The comparison maps the same hashes modulo the physical node count, using stable zero-based numbering. The ideal expected fraction is 1/5 on the join and 1/4 on the leave. `placement.csv` includes the exact key counts for each original node.

The latency experiment places 6,000 keys with 512-byte values across three nodes with 64 virtual nodes each. The production ring classifies each key according to whether its owner changes on a 3→4 join. Eight persistent clients issue one GET at a time, four per population, with deterministic random key selection within each group. Every reply must contain the seeded value. Each run starts a fresh cluster. A monotonic clock timestamps each request and the whole add-node command, including its launch and return. Any request overlapping this interval counts as “during”, even when it starts just before the change. “Moving” describes the full population assigned to the new node, including keys whose individual ranges have already moved or have yet to move. `latency.csv` reports sample counts and nearest-rank percentiles per phase, group and run. Compressed request-level samples preserve the clock offsets used for analysis.

The overhead experiment uses the same storage implementation in standalone mode and behind a router with a single storage node. Both endpoints serve the same preloaded 64-byte value. Each redis-benchmark run uses 16 persistent clients, no pipelining (`-P 1`), and 10,000 GET requests. One discarded warmup per endpoint precedes three measured runs, alternating which endpoint runs first. No membership operations run during this comparison. Results reflect the complete local router path, including its internal TCP hop and ownership check. Redis 8.10.2 benchmark prints a CONFIG-discovery warning for both endpoints because CONFIG is outside the assignment command set. It still measures the requested GET workload.

Raw data and plots are under [results](results/). Machine and tool details are in [environment.txt](results/environment.txt).

## Measured results

On the recorded Apple M3 loopback run, max/mean load was 1.564, 1.249, 1.059 and 1.026 at 1, 10, 100 and 1,000 virtual nodes. At 1,000 virtual nodes, the join moved 20.626% of keys and the leave moved 24.646%, close to the respective ideals of 20% and 25%. The modulo comparison relocated 80.053% and 75.112% of the same keys.

![Load balance and movement](results/placement.png)

The median join took 36.942 ms. Across three fresh clusters, 1,989 moving-key GETs and 2,413 stable-key GETs overlapped a join. The median of the three per-run p50/p99 pairs was 0.149/1.983 ms for moving keys and 0.142/0.527 ms for stable keys. Moving keys showed the greater tail cost, while stable keys continued completing requests. All 130,720 GETs across the before, during and after windows returned the seeded value. The sample sizes and full timing distribution are available to examine variation between the three runs.

Median standalone throughput was 217,391 GET/s, versus 113,636 GET/s through a one-node router, a 47.7% reduction under this client count and payload size. All measurements were on a single host.

![GET latency and throughput](results/runtime.png)
