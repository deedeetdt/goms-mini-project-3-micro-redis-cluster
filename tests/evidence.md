# Official checker runs

The [course checker](https://github.com/cs-muic/goms-2026-t1-tools/tree/c61a64f1c4a60bca14fe0a2e27ded21c0a670bf6/mrc-check) ran on macOS against release binaries on loopback. The two passing runs under “Revised handoff” started with three empty storage processes, 64 virtual nodes per node, one coordinator and two routers. Each used 16 clients, allowed zero failed operations and performed 300 final reads. The optional stop-node hook shut down each drained process.

## Required-case rehearsal, 3 December 2026

A clean release build of the audited baseline (`d063636`) passed its 17 named tests. The expanded suite runs 38 named tests against the same runtime. It includes 12 library tests, 9 bounded tests of storage, lists and placement, and 17 tests that launch real processes. Cargo counts each test function once even when it enumerates thousands of cases. The handout specifies behaviors, checker runs and experiments without prescribing a minimum number of test functions. [Course handout](https://goms.cs.muzoo.io/projects/mini3.html)

| What to demonstrate | What the tests observed |
| --- | --- |
| Acknowledged writes survive a handoff | A stale router resumed after its donor was drained. If its push had executed, it received the original length 1 after a second writer received 2. If storage had yet to execute the push, the two writers received 1 and 2 in the opposite order. Both readers saw the correct two items. |
| A moving key has at most one serving owner | While the receiver's TAKE was held, both nodes refused the moving key. A SET on that key waited and later returned OK. An unrelated SET and GET completed while the gate was still closed. A multi-key EXISTS that crossed the same handoff returned 4 for two present keys listed twice plus one missing key. |
| Stale routers catch up on a slow network | Two clients shared one router. The coordinator produced two routing replies in the same epoch, pointing first to A and then to B. The reply naming B arrived first. After both replies arrived, the clients received lengths 2 and 3 and read the exact final list. |
| Add and remove finish before the CLI returns success | At 3 → 4 → 3 members, the test checked all 98 keys at every live storage process against an independent clockwise owner calculation. It checked both routers and every per-node count reported by status at epochs 3, 4 and 5. The drained node reported zero keys, passed its rejoin readiness check and was shut down before the final reads. |
| Placement uses seed-0 XXH3 on raw bytes | Fourteen hash vectors from C libxxhash matched the Rust runtime for inputs from 0 through 1,025 bytes. The placement test also included an empty key, non-UTF-8 bytes and exact virtual-node boundaries. |
| Clients can use all nine public RESP2 commands | Two routers matched a separate Redis 8.10.2 server on 212 command invocations over three membership states. The comparison checked response types and values, plus error classes for 75 intentionally invalid requests. [Inputs and both replies for every case](redis-command-results.csv) |

The API comparison covered GET, SET, LPUSH, RPUSH, LLEN, LRANGE, EXISTS, PING and SELECT. It exercised absent keys, type changes, multi-element push order, inclusive and negative list bounds, duplicate EXISTS arguments, binary data and database 0. The CSV identifies the router and membership phase. It uses hexadecimal for non-UTF-8 bytes and a length and SHA-256 for large payloads.

### Black-box runs against `d063636`

The course checker used its default 30-second request timeout and zero-failure allowance. All three runs passed on loopback with zero error replies, timeouts, malformed replies or reported safety violations. All three saved histories also passed a separate `mrc-check check --strict` replay.

| Run | Seed / run ID | Workload requests | Final reads |
| --- | --- | ---: | ---: |
| One running router, two joins, two drains, retired nodes stopped | 3041 / `254a43ad` | 13,907 | 150 |
| Two routers, full default 60-second pause/join/resume/drain schedule | 3043 / `4c3905bc` | 117,818 | 300 |
| Two routers, checker schedule empty, operator issued add and remove independently | 3049 / `c14bf137` | 32,397 | 672 |
| **Total** | | **164,122** | **1,122** |

In the operator run, at least 74 acknowledged checker writes started and finished inside the external add-node call. At least 83 did so inside remove-node. The counts include only operations whose entire recorded interval fits inside the CLI invocation even after allowing for uncertainty in the checker's startup time. The README's redis-cli queue and greeting examples still read back correctly after donor shutdown.

### Required experiments

The tagged experiment runner and plotting script were rerun in the temporary grading checkout. The 100,000-key balance and movement CSV matched the submitted CSV byte for byte. Going from 1 to 1,000 vnodes reduced the fullest-node/mean ratio from 1.564 to 1.026. At 1,000 vnodes a join moved 20.626% of keys and a removal moved 24.646%. The corresponding modulo figures were 80.053% and 75.112%.

Across three fresh joins, all 99,286 measured GETs returned the seeded bytes. The median of the per-run p50/p99 values during the join was 0.245/1.729 ms for moving keys and 0.231/0.675 ms for stable keys. Median throughput was 133,333 GET/s direct and 78,125 through a router on this run. These timings describe this machine and workload. [Experiment method](../experiments/README.md)

Run `cargo test --locked` for the full suite. For the three new process cases alone, run `cargo test --locked --test process_cluster course_cases`. The README includes the checker setup and the two-terminal operator demo. [Demo instructions](../README.md#run-the-tests-and-course-checker)

## Expanded migration and command tests, 3 December 2026

At this earlier checkpoint the expanded suite had 34 named Rust tests. Twelve are library unit tests, eight enumerate bounded cases, and fourteen start real processes. The cluster runtime and lockfile match the audited baseline at `d063636`.

| Cases checked | What a failure would show |
| --- | --- |
| 90,720 single-handoff histories | A donor or receiver serves outside its turn, a refused attempt changes a value, a write disappears, or a retry returns the wrong result. The reference model checks the value and which nodes serve it after every step. |
| 512 three-handoff replay patterns | A lost control reply, a late message from an earlier epoch, or a replayed write changes data or grants a former owner permission again. One key moves A → B → A → B while a second key stays writable on A. |
| 6,561 pairs of small rings and 192 single-node membership transitions | An endpoint belongs to the wrong node, a range overlaps another or leaves a gap, or unrelated keys move during a join or departure. |
| 36 storage ranges across 32 shard indices | A wraparound, equal-endpoint, or exact-key boundary transfers the wrong binary key, serves it from two nodes, or corrupts the node key counts. |
| 4,761 list range queries | Redis list slicing returns the wrong elements for empty or populated lists, reversed bounds, negative indices, or signed 64-bit extremes. |

For the 90,720 histories, two clients each issue one logical write and deliver it twice. There are 210 ways to interleave the three ordered coordinator steps with the two ordered deliveries from each client. Each delivery can go to either node (16 combinations). Each client can issue SET, LPUSH, or RPUSH (nine pairs). The key starts absent, as a string, or as a list. At the end, both clients retry at the final owner. The separate three-hop test tries both choices for whether each of the nine GIVE, TAKE, and FORGET messages is replayed. These enumerations treat a storage handler call as a single step. Thread scheduling, packet timing and larger clusters are exercised by the process tests and checker.

The real-process tests include both possible outcomes when a router is paused after sending a push. If storage has already appended the item and the reply is lost, the resumed router returns the original length of 1 after another client receives 2. If the first attempt reaches the donor after revocation, the other client receives 1 and the resumed router receives 2. Both routers read the exact two items in the corresponding order.

Other live cases hold the second of four incoming ranges, so one range is already on the receiver, one is fenced at both nodes and another is still writable on the donor. Eight clients on two routers also perform 128 mixed LPUSH and RPUSH operations across a drain. Each returned length must claim a unique list position, and both routers must return the list reconstructed from those replies. The suite also exercises the first add, address reuse, rejected membership changes, lost READY/SESSION/ROUTES replies, empty and binary keys, and all public Redis commands.

Two temporary changes tested whether the checks detect real regressions. Bypassing receipt replay made the three-handoff test return length 3 for a retry that should return 1. Excluding an exact token from ring lookup made the ring test return owner A for a key that belonged to B. Both tests passed on the original runtime.

Repeating the process suite uncovered a startup failure when a test child tried to bind a port already in use. The launcher now reserves separate port blocks for each test binary and closes TCP probes before starting a child. During unpaced stress repetitions, macOS also returned `AddrNotAvailable` to clients and one five-second test wait expired. The final full suite passed, followed by ten consecutive runs of all 14 process tests spaced six seconds apart, with the same timeouts and assertions.

Run the Rust suite from the project root.

```sh
cargo test --locked
```

### Four additional strict course-checker runs

Each run used a fresh cluster with two routers and three starting storage nodes. The checker used its default 30-second request deadline, a zero-failure allowance and the hook that stops each drained node. Across these runs it completed 175,677 workload requests and 1,008 final reads, with zero error replies, missed deadlines, malformed replies or reported safety violations.

| Schedule | Seed / run | Vnodes per node | Clients | Adds / removals | Workload requests | Final reads |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Default 60 seconds | 1303 / `f6c2779e` | 64 | 16 | 1 / 1 | 117,461 | 300 |
| One shared list, repeated pauses and membership changes | 1307 / `6e6400fb` | 1 | 24 | 16 / 16 | 9,744 | 4 |
| 336 keys, two joins and two removals per cycle | 1319 / `fed60639` | 128 | 32 | 20 / 20 | 47,626 | 672 |
| One router paused during a join, removal and 26-second hold | 1327 / `dd0f9f01` | 8 | 4 | 1 / 1 | 846 | 32 |

The 26-second hold left the longest successful client request at 26.12 seconds against a 30-second deadline. The older 32-second pause is recorded below under “Deliberate deadline overrun”.

With the course checker on PATH, the following commands reproduce the configurations. Each run prints its own history path. Scheduling and workload counts can vary.

```sh
cargo build --release --locked
check_fresh() (
    set -eu
    export MRC_VNODES="$1" MRC_COORD_PORT="$2" MRC_ROUTER_PORT="$3"
    shift 3
    MRC_RUN_DIR=$(mktemp -d)
    export MRC_RUN_DIR
    trap './scripts/stop-cluster.sh' EXIT
    ./scripts/start-cluster.sh
    ./scripts/check-cluster.sh --strict "$@"
)
check_fresh 64 32730 32530 --seed 1303
check_fresh 1 32830 32630 --seed 1307 --clients 24 --list-keys 1 --string-keys 1 \
    --list-frac 1 --max-list-len 1500 --rate 600 --duration 18s \
    --schedule 'sleep:1,stop,add,remove,sleep:1,cont,add,remove' --repeat
check_fresh 128 32930 32430 --seed 1319 --clients 32 --string-keys 256 --list-keys 80 \
    --rate 1700 --duration 24s --schedule 'add,add,sleep:1,stop,remove,remove,cont,sleep:1' --repeat
check_fresh 8 33030 32330 --seed 1327 --clients 4 --rate 40 --string-keys 12 --list-keys 4 \
    --op-timeout 30s --duration 34s --schedule 'sleep:2,stop,add,remove,sleep:26,cont'
```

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

The final project-directory build also passed a pause/add/resume/remove run (seed 41, run `348a6342`): 14,702 successful requests, 300 final reads, and zero failures or violations. At that checkpoint the test harness retained its bound TCP listeners when starting proxy fixtures. Its three process tests passed five consecutive suite runs after that change.
