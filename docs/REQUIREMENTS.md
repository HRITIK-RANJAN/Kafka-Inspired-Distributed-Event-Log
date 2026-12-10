# Requirements

## The brief (project 28)

> Implement brokers storing partitioned, append-only topic logs with offsets.
> Producers route by key; each partition has a leader and replicated followers,
> with a commit watermark restricting what consumers can read. Support consumer
> groups, partition assignment, and durable committed offsets. Use a small
> consensus-backed ownership service so a failed leader is replaced without two
> active owners. Demonstrate leader failure, consumer restart, and rebalancing;
> verify that committed records survive. Report throughput and recovery time, and
> state at-least-once delivery and ordering within a partition.

## Functional requirements

IDs are referenced from the README coverage table, the code comments and the
scenarios in `results/REPORT.md`.

| ID | Requirement | Status |
|---|---|---|
| FR-1 | Partitioned, append-only topic logs with offsets, stored on disk | ✔ segments + sparse index |
| FR-2 | Producers route by key (same key → same partition) | ✔ FNV-1a hash |
| FR-3 | Each partition has a leader and replicated followers | ✔ pull-based replication |
| FR-4 | A commit watermark (HW) limits what consumers read | ✔ HW = min LEO over the ISR |
| FR-5 | Consumer groups with partition assignment | ✔ range, round-robin, sticky |
| FR-6 | Durable committed offsets | ✔ Raft-replicated, survive a full restart |
| FR-7 | Consensus-backed ownership service | ✔ 3-node Raft |
| FR-8 | A failed leader is replaced without two active owners | ✔ Raft elections + leases + epochs |
| FR-9 | Demonstrate leader failure, consumer restart, rebalancing | ✔ demo scenarios + shell scripts |
| FR-10 | Verify committed records survive | ✔ prefix digests, verifier |
| FR-11 | Report throughput and recovery time | ✔ `bin/bench`, `results/REPORT.md` |
| FR-12 | State at-least-once delivery and per-partition ordering | ✔ README *Guarantees* |

## Beyond the brief

Added so the log behaves like a production-style system, and each one is tested:

| ID | Capability | Why it matters |
|---|---|---|
| EX-1 | Segmented log, sparse index, CRC frames, torn-tail recovery | bounded recovery time, corruption detection |
| EX-2 | Retention by size and age, never above the HW | bounded disk use without losing committed data |
| EX-3 | Leader-epoch truncation (KIP-101) | followers never keep a divergent tail, never drop committed data |
| EX-4 | Idempotent producers (pid + sequence, whole-batch replication) | no duplicates when acknowledgements are lost, even across a leader change |
| EX-5 | Backpressure (bounded uncommitted tail, consumer `-max-unacked`) | a slow ISR cannot make the leader's tail or a consumer's window grow without bound |
| EX-6 | Sticky assignor | fewest partitions move on a membership change |
| EX-7 | Software fault injection (isolate, delay, drop, lose-ack) | test partitions and lost acks without root or `tc` |
| EX-8 | JSON `slog` logs, `/metrics`, `klctl` status commands | observable in operation |
| EX-9 | JSON configs with flag overrides, Docker/compose, helper scripts | reproducible deployment |
| EX-10 | Integration tests in one process, with the race detector | fast regression coverage of the distributed paths |

## Non-functional requirements

* Standard library only (no third-party Go modules; `go.mod` has none).
* Every claim in the README is backed by a check in `results/REPORT.md` or a test.
* Each experiment injects a real fault (SIGKILL, SIGSTOP, software isolation)
  and checks an invariant, not just a happy path.
* Plain, small, layered packages: the state machine, the log and the assignors
  are pure and unit-tested without a network.

## Out of scope

Transactions / exactly-once across partitions, log compaction, dynamic
partition reassignment, TLS/auth, multi-machine benchmarking, cooperative
(incremental) rebalancing (project 49).
