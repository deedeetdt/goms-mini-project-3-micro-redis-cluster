# Migration correctness review

Reviewed runtime source at `44c6f3f`. A and B are storage processes, R is a router, and a transfer ID is the membership epoch and the two endpoints of one moving interval.

## A. Verdict

I found no execution under the course model that loses an acknowledged mutation, grants simultaneous permission to two nodes, or applies the same router-issued mutation twice. A successful removal also waits for the donor's retained export to be released. These conclusions assume one coordinator, requests through the cluster routers, live processes and eventual communication. A claim about response time needs more than those safety properties.

## B. Confirmed limits on the availability requirement

### A client deadline can expire after B already owns the key

1. A revokes the interval and returns its snapshot. B installs it, grants ownership and sends its acknowledgment.
2. Delay that acknowledgment. A router that already points at B appends `pear` successfully. A different router still points at A.
3. The second router sends `LLEN` to A. A refuses it, and each refresh still identifies A. A 100 ms client deadline expires.
4. Release the acknowledgment. The coordinator publishes B and the outstanding read returns 2.

An additional run against the reviewed release's source held the acknowledgment, observed the 100 ms expiry, then received 2 from the same pending operation. This schedule breaks a literal deadline reading of R5/R7 with a finite delay and a two-item list. The minimum correction to the guarantee is to specify bounds on communication, processing and router pauses when promising a finite client deadline.

### A pause can exceed the official checker's deadline

1. Two active clients use different routers. Pause one router for 32 seconds after the workload starts.
2. Its client waits for a reply. The checker's default 30-second deadline expires while the other router continues serving.
3. Resume the paused router. Run `dba1dfb3` finished with 404 successful requests, one timeout, 300 final reads and zero reported safety violations. The checker returned failure for availability.

This run deliberately exceeded the deadline. The two grading schedules in the verification record both passed with zero failed operations. [Checker results](../tests/evidence.md)

### Continuous membership churn can outpace one request

1. R learns A owns the key. Delay its command until the coordinator has finished moving the key to B. A refuses.
2. R refreshes and learns B. Delay its retry until a second, sequential change has moved the key back to A. B refuses.
3. Repeat. Every individual message arrives, every change finishes, and the request can still exceed its deadline.

This is a schedule derived from the retry loop. Eventual service requires an opportunity for a retry to reach a current owner, which a finite set of changes followed by stable ownership supplies. [Router forwarding](../src/router.rs)

## C. Invariants I1–I6

| Invariant | Finding and proof obligation |
| --- | --- |
| I1 · At most one owner | At completed change boundaries the node leases agree with the published ring. The first add starts with no serving owner. For later moves the coordinator awaits revocation on A before sending TAKE to B. Import finishes before B grants permission. A retained snapshot grants no serving rights. |
| I2 · Stale grants | New transitions must pass the epoch check on every overlapping span. Replaying the exact outstanding GIVE or TAKE returns bytes or OK without changing a lease. On A→B→A the live node retains the revocation epoch. A fresh process at a reused address starts empty. The proof relies on the difference between an old TCP connection and a new connection to that address. |
| I3 · No lost acknowledged mutation | At completed boundaries the serving owner holds the shard record. In-flight transfers can temporarily hold unservable records on either side. The client command holds ownership-read through both the value update and receipt. GIVE waits, revokes, and retains the export until B confirms. A repeated TAKE acknowledges the earlier install without writing the old value back. A delayed FORGET can discard only its matching export. |
| I4 · No duplicate mutation | A session ID is unique, and records retain receipts across SET and migration. The ID is fixed before the router's retry loop. The node serializes the value and receipt together. Another session can append or replace the value without deleting the earlier receipt. One outstanding request per session makes a single last receipt per session and key sufficient. A manual resubmission on a new client connection is a new operation. |
| I5 · Stable-key progress | A command acquires ownership-read and then its shard. GIVE releases ownership-write before extraction. TAKE releases its shard locks before acquiring ownership-write. Network waits hold neither. An independent command can finish while a handoff is held. CPU, shard and node-wide ownership contention still affect latency. |
| I6 · Eventual service | Once the cluster has an owner, fair scheduling, eventual communication, resumed routers and an opportunity to reach a serving owner establish progress. B's acknowledgment and route publication are distinct events. A keyed command on an empty cluster gets an explicit error. |

The coordinator finishes each interval, including export cleanup, before it starts the next. A fresh TAKE also checks that the receiver has no outgoing export pending. The transfer ID is exactly the membership epoch and both hash boundaries.

The router's epoch is advisory on data requests. An old request reaching the right owner can execute. One reaching the wrong owner is refused before touching the shard. Route revision comparisons prevent an older refresh response from replacing a newer cache. [Storage](../src/storage.rs) · [Coordinator](../src/coordinator.rs) · [Router](../src/router.rs)

### First add and address reuse

1. Start a coordinator and router with zero storage members. Hold the first storage node's TAKE acknowledgment after installation.
2. A client GET refreshes against the still-empty published ring and receives the no-storage error.
3. Drop that acknowledgment so the coordinator retries. The exact TAKE receives OK, the first add completes, and the same client can write and read.

This startup boundary was observed separately. The normal launcher adds the storage nodes before exposing router ports. For a later remove and re-add of the same address, the regression test held a route refresh across the change. The original push returned 2 from the new owner and the final list contained both items once.

## D. Hardening outside the failure model

A permanently silent connection can hold a transfer open, and a process exit can destroy memory. Both are outside the course assumptions. Measuring time spent awaiting each transfer step would help distinguish slow copying from a delayed acknowledgment. The existing per-key receipt table also grows with distinct writer sessions. Any reclamation rule would need to cover a router paused with an unresolved request.

An independent source-only review using Claude Opus 5.5 at high effort found no concrete safety violation. Its suggested fixed-age receipt cleanup would introduce a duplicate under the permitted pause model.

1. A router's push executes, its response is interrupted and the router is paused before it retries.
2. Membership changes continue. A policy discarding receipts after a fixed number of epochs drops the receipt while the key survives.
3. The router resumes and retries the original ID. Without the receipt the current owner appends the item again.

The submitted code retains that receipt. Checking an idle socket is also only an optimization. A connection can fail after the peer applied a command, so retry safety comes from the receipt. Storage lock admission policy depends on the platform. The code provides no portable worst-case wait time for a stable request. [Rust lock documentation](https://doc.rust-lang.org/std/sync/struct.RwLock.html)

## E. Demo questions

| Question | What to explain |
| --- | --- |
| Can two machines hold the same bytes? | Yes. A can retain the export after B starts serving. A's revoked lease prevents it from answering a data command for that interval. |
| A push originally returned 1. Another client pushes before the first reply is recovered. What does the retry return? | It returns 1 from the receipt. The current list has length 2 and contains the first item exactly once. |
| What if A loses its GIVE reply or B loses its TAKE reply? | A can return the same export. B can acknowledge the exact installation again, including after a newer write. The coordinator never treats a general ownership error as confirmation. |
| When can the operator stop A? | After remove-node reports success. All intervals have moved, the new routes are published, and donor cleanup is acknowledged. A paused router can refresh after A has stopped. |
| Why can't a passing checker prove every client meets its deadline? | The checker exercises particular delays. Holding B's acknowledgment can keep a router pointing at A even when B can already serve the key. |

The regression suite covers a reused address during refresh, three interrupted control replies in one removal, an interrupted client-write reply, a held copy and a paused router. [Run details](../tests/evidence.md) · [Process tests](../tests/process_cluster.rs)

A separate in-memory audit executed the production storage handlers through 512 combinations of repeated GIVE, TAKE and FORGET messages across three successive handoffs. It checked donor refusals, a stable key, exact list contents, the original push reply and delayed cleanup. This is bounded storage-level evidence. The network and process checks are listed separately above.
