# Mini Project 3 · Micro-Redis Cluster

Connect plain `redis-cli` to either router. Both routers read and write the same in-memory keyspace, even as an operator adds and drains storage nodes. The coordinator manages membership. Storage nodes decide which keys they can serve. The four executables communicate over TCP and use Rust with Tokio. [Course handout](https://goms.cs.muzoo.io/projects/mini3.html)

## Start a local cluster

Install Rust with Cargo, Python 3.9 or newer, and the Redis command-line tools. The launch and demo scripts use a POSIX shell on macOS or Linux. From the repository root:

```sh
cargo build --release --locked
./scripts/start-cluster.sh
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting
redis-cli -p 6379 RPUSH queue first second
redis-cli -p 6380 LRANGE queue 0 -1
redis-cli -p 6380 EXISTS queue greeting queue
```

The second router returns `hello`, both queue entries in order, and an existence count of 3. The script starts two routers on 6379–6380, one coordinator on 7000, and three storage nodes on 7001–7003, with 64 virtual nodes each. It records logs, PID files, and process identities in `run/`. If those ports are occupied, set `MRC_ROUTER_PORT` and `MRC_COORD_PORT` in the shell before running the scripts. Choose two free consecutive router ports and at least five free consecutive coordinator/storage ports. `MRC_VNODES` sets the virtual-node count at startup.

To join and remove a node while the cluster is running:

```sh
node=$(MRC_NODE_SEQ=1 ./scripts/start-node.sh)
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 add-node "$node"
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 remove-node "$node"
MRC_NODE_ADDR="$node" ./scripts/stop-node.sh
redis-cli -p 6380 LRANGE queue 0 -1
./scripts/stop-cluster.sh
```

Add and remove return after all affected intervals reach their new owners. A second concurrent membership command receives a busy error. Status reports the epoch, interval progress, and live per-node counts. During a transfer the counts are sampled individually and can change between reads. Stopping the cluster discards its contents.

For separate machines, start `coordinator --listen <bind-addr> --vnodes 64`, an empty `storage-node --listen <bind-addr>` on each storage host, and `router --listen <bind-addr> --coordinator <reachable-coordinator-addr>` on each router host. Add each storage node by a single consistent, reachable host:port. A wildcard address is for listening only. Use these internal services on a trusted network. Clients connect to router ports.

## Commands

| Command | Result |
| --- | --- |
| GET key / SET key value | Binary-safe string or nil / OK. SET replaces a list as well as a string. |
| LPUSH or RPUSH key value [value ...] | Push on the specified end and return the new length. |
| LRANGE key start stop / LLEN key | Inclusive slice with Redis negative-index semantics / length. Missing keys return an empty array or zero. |
| EXISTS key [key ...] | The router sums individual owner replies, counting duplicate arguments. |
| PING [message] / SELECT 0 | Router-local pong or echo / OK. Other databases return an error. |

## How a write survives a move

The ring hashes raw key bytes with 64-bit xxh3, seed zero. Each virtual node hashes the advertised address followed by `#` and its decimal ordinal. The first token greater than or equal to the key hash owns it, wrapping at the top. Tied tokens use the lexicographically smaller address. A router caches this table and its revision. A storage node maintains its own table of owned and revoked hash intervals.

Suppose `queue` moves from A to B. A membership change increments the epoch and compares the old and target rings at their combined boundaries. The coordinator transfers one changed interval `(lo, hi]` at a time.

1. The coordinator sends `GIVE` to A. A takes an exclusive ownership lock, waits out commands that have already passed their ownership check, and revokes the interval. Every client operation holds a shared ownership lock through its data access. A newly arriving push therefore either finishes before revocation or gets a refusal before changing anything. This applies to absent keys too.
2. A releases the ownership lock, detaches keys using a hash-ordered index, and sends a typed snapshot through the coordinator. It includes complete strings, ordered lists, and the receipts for previous mutations. Other ranges can serve while this copy is in flight. Storage holds shard locks briefly for individual hash buckets and releases them before serialization or network I/O.
3. B receives `TAKE`, verifies the interval, epoch and entries, installs them, then grants itself ownership. B can serve only after A has revoked its permission. In the gap neither can serve the key. A delayed transfer command cannot restore an older grant because every span retains its last change epoch.
4. Once B confirms, the coordinator publishes the new owner of this interval and increments the routing revision. After the last interval it publishes the compact final ring. This sequencing applies to a join and to each interval of a departing node.

A router that contacts the wrong node gets `REFUSED`, refreshes the table, and retries with a short delay if the transfer is still running. Older refresh responses cannot replace newer revisions. Storage checks current ownership even when a router sends an old epoch. Unchanged keys can therefore run without waiting for a metadata refresh. Membership completion never waits for a paused router.

Each writing client connection obtains a unique session ID from the coordinator. Its router numbers mutations in client order. Each key records the most recent mutation and reply for each writing session under the same lock as the data. If a push executes just before A retires and its response is interrupted, the router retries the same identity at B. B returns the original length, even if another client has pushed since. Only one operation is outstanding per session, so one receipt per session per key suffices. This also prevents a late SET retry from overwriting a newer value.

## Run the tests and course checker

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

The process tests need local TCP sockets and POSIX signals. They hold a real range transfer open, suspend a router, stop a drained donor, and deliberately interrupt an already-applied write's reply.

Build the course checker once. Run the following from the cluster repository in a shell with Git and Cargo:

```sh
tools_dir=$(mktemp -d)
git clone https://github.com/cs-muic/goms-2026-t1-tools.git "$tools_dir/tools"
git -C "$tools_dir/tools" checkout c61a64f1c4a60bca14fe0a2e27ded21c0a670bf6
cargo build --release --locked --manifest-path "$tools_dir/tools/mrc-check/Cargo.toml"
export MRC_CHECK="$tools_dir/tools/target/release/mrc-check"
./scripts/start-cluster.sh
./scripts/check-cluster.sh --seed 3
./scripts/stop-cluster.sh
```

The wrapper supplies both routers, the three original storage addresses, the fresh-node and drain hooks, the control CLI prefix, the second router's PID file, and a JSONL history path. The default schedule pauses a router, adds a node, resumes the router, and drains a node. Start a fresh cluster for each checker run. To inspect a saved run, use `"$MRC_CHECK" check <history.jsonl>`. [Verified schedules and results](tests/evidence.md)

**Live demo.** Start a fresh cluster, run `./scripts/check-cluster.sh --schedule "" --duration 120` in one terminal, and use the add/status/remove commands above in another. Keep one terminal available for a cross-router read and stop the cluster after the checker finishes.

## Experiments

With 100,000 distinct keys across four nodes, increasing virtual nodes per physical node from 1 to 10, 100 and 1,000 reduced the fullest-node/mean load ratio from 1.564 to 1.249, 1.059 and 1.026. At 1,000 virtual nodes, adding a fifth node moved 20.626% of keys (ideal 20%). Removing one of the original four moved 24.646% (ideal 25%). Plain hash modulo node count moved 80.053% and 75.112% for those same operations.

![Balance and movement across four virtual-node counts](experiments/results/placement.png)

Three local joins with 6,000 seeded 512-byte values and eight concurrent readers took a median of 36.94 ms. Of 130,720 correct GET replies, 1,989 for moving keys and 2,413 for stable keys overlapped a join. The table gives the median of the three per-run percentiles. Keys are grouped by whether their owner changed during the whole join, so individual requests may precede or follow their own interval's cutover.

| GET during join | p50 | p99 |
| --- | ---: | ---: |
| Moving keys | 0.149 ms | 1.983 ms |
| Stable keys | 0.142 ms | 0.527 ms |

The moving-key tail shows the cost of handing off a range and refreshing a stale route. The stable population continued completing requests during the same joins. With 16 clients reading a single 64-byte value on loopback, direct standalone storage served a median 217,391 GET/s. A router in front of a single node served 113,636 GET/s, a 47.7% reduction. These timings include the router's TCP hop on this machine. Network distance, value size, contention and range size can change them. [Reproduction instructions, raw samples and environment](experiments/README.md)

![Latency by key group and direct versus routed throughput](experiments/results/runtime.png)

## Where AI got it wrong

The first router implementation retried explicit ownership refusals but returned an I/O error whenever a storage connection closed during a request. A deterministic process test intercepted a successful RPUSH reply, moved the key, applied a second push through another router, then closed the original response stream. The first client received an unexpected EOF instead of its original length of 1. Repeating the push without its identity would have appended it twice. Moving the mutation receipt with the list fixes both problems. The regression now checks the original reply and the final list through both routers.

## Limits

The assignment assumes live processes and eventual network delivery. Data, receipts, and membership state live in memory. A failed internal transfer leaves the coordinator showing an unfinished change for diagnosis. The design provides no replica or recovery log. A very large value or heavily loaded interval can increase the duration of its handoff. Receipts consume memory proportional to the number of distinct writer sessions per key. Multi-key EXISTS reads one key at a time and does not provide a cluster-wide atomic snapshot.
