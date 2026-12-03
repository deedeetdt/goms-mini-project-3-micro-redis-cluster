# Official checker runs

The [course checker](https://github.com/cs-muic/goms-2026-t1-tools/tree/c61a64f1c4a60bca14fe0a2e27ded21c0a670bf6/mrc-check) ran on macOS against release binaries on loopback. Each run started with three empty storage processes, 64 virtual nodes per storage node, one coordinator, and two routers. The checker used 16 clients and its default limit of zero failed operations. Each run also performed 300 final reads after the workload. The optional stop-node hook shut down each drained process.

## Revised handoff at `44c6f3f`

All 12 unit tests and all five real-process tests passed. The address-reuse test holds a route refresh between removing a process and re-adding its address. The original client receives list length 2. The handoff test drops one processed reply each for GIVE, TAKE, and FORGET. A stale router on the receiver appends a second item before TAKE is retried. The coordinator completes the removal, both items survive, and the donor rejoins at the same address.

| Strict checker schedule | Seed | Run ID | Workload requests | Final reads | Errors, timeouts, malformed replies, violations |
| --- | ---: | --- | ---: | ---: | ---: |
| Default 60 seconds | 3 | 1e961447 | 117,393 | 300 | 0 |
| Router paused during join, removal and donor shutdown, then another join and removal | 23 | c245cccc | 22,823 | 300 | 0 |

Each command starts with a fresh cluster as described in the README.

```sh
./scripts/check-cluster.sh --strict --seed 3
./scripts/check-cluster.sh --strict --seed 23 --schedule 'sleep:1,stop,add,remove,sleep:1,cont,add,remove' --duration 12
```

The default run recorded 0.57 ms p50, 5.74 ms p99 and a 2,549.91 ms maximum across successful requests. The checker counts a client timeout as an unknown outcome. A held receiver acknowledgment or a paused router can exceed a client's deadline even when the data remains safe.

### Deliberate deadline overrun

A separate strict checker run (`dba1dfb3`, seed 51) used two clients and paused one router for 32 seconds. The default per-operation timeout was 30 seconds. Of 405 workload requests, 404 succeeded and one received no reply before the deadline. All 300 final reads completed and the checker reported zero safety violations. This run intentionally fails its availability check. The two passing grading schedules above use shorter pauses.

```sh
./scripts/check-cluster.sh --strict --seed 51 --clients 2 --rate 20 --schedule 'sleep:1,stop,sleep:32,cont' --duration 36
```

## Earlier runs before transfer retries

| Schedule | Seed | Run ID | Workload operations | Failed / malformed replies | Verdict |
| --- | ---: | --- | ---: | ---: | --- |
| Static, 5 s | 13 | c53885e9 | 9,799 | 0 | PASS |
| Default pause, add, resume, remove, 60 s | 3 | e5bdc495 | 117,722 | 0 | PASS |
| Add, pause, remove, resume, add, remove, 8 s | 23 | 46f46f21 | 15,970 | 0 | PASS |

For the default run the router resumed 2.12 seconds after the stop signal. The checker reported 0.77 ms p50 and 5.95 ms p99 over all successful requests, with a 2,123 ms maximum. See the separate [experiments](../experiments/README.md) for latency split by key movement.

To reproduce, start a fresh cluster for each command using the README instructions. The wrapper writes a full JSONL history into the run directory and takes the same extra options as `mrc-check run`. Timing and operation counts vary.

```sh
./scripts/check-cluster.sh --seed 13 --schedule "" --duration 5
# Stop and start the cluster again before each of the following commands.
./scripts/check-cluster.sh --seed 3
./scripts/check-cluster.sh --seed 23 --schedule 'sleep:1,add,stop,remove,cont,add,remove' --duration 8
```

Three additional integration tests launch real processes with isolated ports. One keeps a client session open across router suspension, node removal and donor shutdown, then checks duplicate-key EXISTS, all three list entries and final membership. A second test holds the destination's first range import at a TCP barrier. It verifies that the donor refuses a write to an absent moving key while an unrelated list accepts a write before the copy resumes. A third test withholds a successful push reply, drains its donor, performs a later push, and then closes the held connection. The original client receives the original length and the list retains exactly two entries.

```sh
cargo test --locked --test process_cluster
```

A separate clean source build used isolated ports, rehearsed SET/GET and list/EXISTS through both routers with redis-cli, added and removed a fresh node, then passed the full default schedule (run `0646ea74`). It served 117,766 workload requests and 300 final reads, with zero timeouts, error replies, malformed replies, or safety violations. The scripts stopped all the rehearsal processes afterward.

The final project-directory build also passed a pause/add/resume/remove run (seed 41, run `348a6342`): 14,702 successful requests, 300 final reads, and zero failures or violations. The local test harness retains its bound TCP listeners when starting proxy fixtures. Its three process tests passed five consecutive suite runs after that change.
