# Project 28 — Kafka-Inspired Distributed Event Log

Brokers store partitioned, append-only topic logs on disk. Producers route
records by key. Each partition has a leader and replicated followers, and a
**high watermark** (commit point) limits what consumers can read. Consumer
groups get partition assignments and durable committed offsets. All ownership
lives in a **3-node Raft ownership service**: partition leaders, leader epochs,
in-sync replica sets, group generations and offsets. A failed leader is
therefore replaced without ever having two serving owners.

Beyond the brief, the log is segmented with retention, producers are
idempotent, queues are bounded (backpressure), assignment strategies are
pluggable (range / round-robin / sticky), and failures can be injected without
root. Pure Go standard library, no third-party modules.

![architecture](docs/architecture.png)

Docs: [Architecture](docs/ARCHITECTURE.md) · [Requirements](docs/REQUIREMENTS.md) ·
[Experiment report](results/REPORT.md) · [PDF report](docs/report/report.pdf)

## Quick start

Requires Go 1.27+. Python 3 + matplotlib are needed only for the graphs.

```
make build          # bin/{metad,broker,producer,consumer,klctl,verifier,demo,bench}
make test           # 56 unit + integration tests, race detector (~1 min)
make demo           # 11 scenarios against real processes -> results/REPORT.md (~2.5 min)
make bench          # repeated measurements -> experiments/*.csv (~25 min); make plots
```

### A local cluster you can poke at

```
scripts/cluster.sh start                      # 3 x metad (Raft, :7901-7903) + 3 brokers (:7911-7913)
bin/klctl create orders 6 3                   # topic: 6 partitions x 3 replicas
bin/producer -topic orders -count 100000 -out /tmp/acked.jsonl
bin/consumer -group g -topic orders -id c1 -assignor sticky &
bin/klctl metadata | group g | lag g | meta-status | status <addr> | metrics <addr>
scripts/cluster.sh kill broker2               # SIGKILL; also pause / resume / restart / stop / clean
bin/verifier -topic orders -acked '/tmp/acked.jsonl' -group g -sinks 'c1.sink'
```

Every scenario also exists as a short shell script that prints what to look at
(start a cluster first):

| Script | Shows |
|---|---|
| `demo-join.sh` | consumers join a group while records flow (6 → 3/3 → 2/2/2) |
| `demo-leave.sh` | graceful leave: partitions reassigned in tens of ms |
| `demo-crash.sh` | `kill -9` a consumer: reassigned after the session timeout |
| `demo-fencing.sh` | frozen consumer wakes up: its stale-generation commit is refused |
| `demo-duplicates.sh` | crash between processing and commit: re-delivery, nothing skipped |
| `demo-broker-failover.sh` | `kill -9` a partition leader under load |
| `demo-meta-failover.sh` | `kill -9` the Raft leader of the ownership service |
| `demo-partition.sh` | network partition by software isolation |
| `demo-idempotence.sh` | 20 % lost acks: duplicates without producer ids, none with |
| `demo-backpressure.sh` | frozen follower, bounded uncommitted tail, slow consumer |
| `demo-retention.sh` | 64 KB segments, 400 KB limit, late consumer |
| `run-experiments.sh`, `bench-throughput.sh` | the repeated measurements and graphs |

Also: `configs/*.json` (flags override), `Dockerfile` and `docker-compose.yml`
(**not run**: Docker is not installed on the development machine).

## Requirement coverage

| Requirement (brief #28) | Where | Proven by |
|---|---|---|
| Partitioned, append-only topic logs with offsets | `internal/storage`: segments, sparse index, CRC frames | `basic`, `retention`, storage tests |
| Producers route by key | `client.PartitionFor` (FNV-1a mod partitions) | `basic` (per-key order) |
| Leader + replicated followers | followers pull (`partition.fetchLoop`) | `basic` (3 replicas identical) |
| Commit watermark limits reads | HW = lowest log end over the ISR; fetch stops at HW | `basic`, `leader-failure` |
| Consumer groups, assignment, durable offsets | `meta/fsm.go`: generations, assignors, offsets as Raft entries | `consumer-groups`, `assignors`, `meta-failover` |
| Consensus-backed ownership service | `internal/meta` on `internal/raft` (3 nodes) | `meta-failover`, `network-partition` |
| Failed leader replaced without two active owners | Raft elections, ISR-only, leases, epochs | `leader-failure`, `zombie` (≤ 1 serving leader in every sample) |
| Demonstrate leader failure, consumer restart, rebalancing | | `leader-failure`, `consumer-groups`, scripts |
| Verify committed records survive | pre-crash committed prefix digests on the new leader; verifier | `leader-failure` |
| Report throughput and recovery time | `bin/bench`, `results/REPORT.md` | below |
| State at-least-once delivery and per-partition ordering | *Guarantees* below | `leader-failure`, `consumer-groups` |

Extras: segments and retention, KIP-101 epoch truncation, idempotent producers,
backpressure, three assignors, fault injection, JSON logs and `/metrics`
([docs/REQUIREMENTS.md](docs/REQUIREMENTS.md)).

## Guarantees (stated)

* **Commit.** A record is committed when it is below the HW, i.e. stored on
  every in-sync replica, with `min.insync = 2`. Committed records survive any
  single broker failure. (By default brokers do not fsync, like Kafka: a
  committed record is safe while one ISR member's process survives. With
  `-fsync` an append counts toward the HW only once on disk.)
* **Producer delivery.** Retries make delivery at-least-once; the default
  idempotent producer removes the duplicates: a batch resent after a lost
  acknowledgement or a leader change is recognised by `(producer id,
  sequence)` and acknowledged at its original offsets. With `-idempotent=false`
  a resend can be stored twice.
* **Ordering.** Within a partition, per key. One batch in flight per
  partition, retried before the next is sent. No order across partitions.
* **Consumer delivery: at-least-once.** A member flushes its output, then
  commits with its generation. A crash or revocation re-delivers what was
  processed after the last commit; nothing is ever skipped (`skipped = 0` in
  every verifier run).
* **No two active owners.** Three fences: only Raft decides (elections are
  epoch-conditional entries, ISR-only); a lease the broker honours before the
  service may elect (0.8 s < 1.2 s); epochs checked on fetch, `EpochEnd` and
  `AlterISR`. See [ARCHITECTURE.md](docs/ARCHITECTURE.md) §4.

## Results

All processes on one laptop (10 cores, macOS), 3 brokers, 3 Raft nodes,
replication 3, `min.insync` 2. Full detail, every check and the injected
failures: [results/REPORT.md](results/REPORT.md) (**11/11 scenarios, 73
checks pass**). Graphs and CSVs in [experiments/](experiments/); repeated runs
give mean ± SD.

### Expected versus measured

| What | Expected | Measured |
|---|---|---|
| Raft leader of the ownership service killed | election timeout 150–300 ms | **190 ± 21 ms** (6 runs); producers paused **5.5 ± 2 ms**, 0 lost, 0 duplicates |
| Partition leader killed under load | broker timeout 1.2 s + election | detected and replaced **1,212 ± 25 ms**, longest produce pause **1,312 ± 2 ms** (6 runs); 0 lost, 0 duplicates |
| Consumer killed (`kill -9`) | session timeout 1.5 s | partitions reassigned **1,510–1,541 ms** after the kill at every group size; consuming again 1.6–1.75 s |
| Consumer joins / leaves gracefully | about one round trip | reassigned in **25–39 ms**, no timeout involved |
| Frozen leader replaced, then resumed | zombie refused at once | `LeaseExpired` at once; max 1 serving leader over 140 samples |
| Isolated leader broker (software partition) | lease expiry, then replacement | replaced in 1,325 ms; isolated broker reported `leaseValid=false`; healed broker back as follower |
| Producer throughput, 1 producer, 6 partitions | one batch in flight per partition limits it | acks=all **688 ± 26 k records/s**; acks=1 738 ± 69 k; 4 producers 811 ± 57 k |
| Cost of idempotence | small | −4 % (1 producer: 688 k vs 719 k), −9 % (4 producers: 811 k vs 893 k) |
| Broker `-fsync` | much slower (device flush) | 57 k (inline) → 66 k (group commit) → 86 k records/s (group commit, batch 2000) |

Rebalance time and backlog drain rate, 6 partitions, 3 runs each
([experiments/summary.csv](experiments/summary.csv)):

| Change | Reassigned after | Why |
|---|---|---|
| join, graceful leave | 25–39 ms | one Raft entry + one heartbeat round |
| crash, freeze (`SIGSTOP`) | 1.51–1.55 s | the 1.5 s session timeout; nothing faster is possible without risking false evictions |

Backlog drain rate after the change versus a capacity model. One consumer
handled ≈ 3,500 records/s here (250 µs of simulated work per record) and a
partition is read by one consumer, so a group drains at `3500 × 6 / ceil(6 /
members)` (bar = measured, line = model; see `experiments/drain_rate.png`):

| members after | model | measured |
|---|---|---|
| 1 (leave/crash from 2) | 3,500 | 3,524 / 3,498 |
| 2 (from 3) | 7,000 | 6,878 / 6,158 |
| 3 (join from 2) | 10,500 | 10,187 |
| 4 (join from 3) | 10,500 | 9,733 |
| 5 (leave/crash from 6) | 10,500 | 9,893 / 8,835 |
| 6 (join from 6, 7th idle) | 21,000 | 19,937 |
| 3 (leave/crash from 4) | 10,500 | 7,687 / 7,133 (68–73 %) |
| 5 (join from 4) | 10,500 | 7,628 (73 %) |

The three runs that start from 4 members reach only 68–73 % of the model; I did not
find out why (all of these processes share one machine's CPU).

Re-delivered records after a membership change: 340 (2 consumers, leave) to
3,800 (4 consumers, freeze). They grow with group size because a commit is a Raft
entry (the ownership service fsyncs), so a consumer's committed offset lags its
position by more than the 50 ms commit interval. This is the cost of **eager**
rebalancing; a sticky assignor reduces what moves (below), cooperative
rebalancing (project 49) would remove the pause.

## Analysis → improvement

| Finding | Change | Before → after |
|---|---|---|
| A partition was one ever-growing file with an in-memory index | Segments + sparse index + retention (only below the HW) | 26.7 MB written per replica set kept at 3.2 MB total; 776 segments deleted; late consumer starts at the log start |
| Lost acks made producers resend: duplicates stored (at-least-once only) | Idempotent producers: `(pid, seq)` on every record, whole-batch replication, dedupe state rebuilt from the log | 20 % lost acks for 5 s: **69,479 duplicates (5.7 %) → 0**; 1,705 resends recognised |
| A stalled follower let the leader's uncommitted tail grow without bound (acks=1 producers do not wait) | Leader refuses beyond `LEO − HW` > limit with a retry hint; producers wait and resend the same batch | uncommitted tail **2,030,272 → 3,000** records; 0 lost, 0 duplicates, 0 producer errors |
| A slow consumer can have an unbounded delivered-but-uncommitted window (a crash makes the next owner redo it all) | `-max-unacked` cap per partition | window **2,934 → 500** |
| Range/round-robin move many partitions on each membership change | Sticky assignor | 12 partitions over 1→2→3→4→3 members: **range 22, round-robin 32, sticky 16** moved |
| `-fsync` mode: leader fsynced under the partition lock (earlier work) | Group commit outside the lock | 57 k → 66 k records/s (batch 500), 86 k with batch 2,000 |
| Drain-rate experiment showed 6 consumers draining no faster than 3 (8,975 rec/s) | Workload keys `k0..k63` hash unevenly: two partitions got 1.5× the mean, and one consumer per partition made the hottest partition set the drain time. The benchmark now uses keys balanced over partitions | 6-member drain **8,975 → 19,937 rec/s**, matching the capacity model |

### Where the time goes

* **Partition leader failover (≈ 1.3 s pause)** is almost all failure
  detection: the 1.2 s broker timeout. It cannot simply be lowered: the broker
  lease (0.8 s) must outlast an ownership-service election (≈ 190 ms plus a
  heartbeat round), or every metadata failover would stall producers. The
  current settings make metadata failovers invisible (5.5 ms) at the cost of
  slower broker failover.
* **A dead follower pauses its partitions too (≈ 0.7 s)**: the HW cannot pass a
  member still in the ISR until the leader removes it (lag.max 500 ms + one
  Raft commit). That is what acks=all meaning *all in-sync replicas* costs.
* **acks=1 is barely faster than acks=all** here (738 k vs 688 k). Followers on
  the same machine replicate in a fraction of a millisecond, so the producer
  client (JSON encoding, one batch in flight per partition) is the bottleneck.
* **Idempotence costs 4–10 %** (extra per-record fields and the dedupe check).

## Bugs and surprises found by the experiments

* **Measurement:** key skew in the benchmark workload (above). Also the first
  drain experiment always printed `NaN`: producers at 3,000 records/s never
  outran the consumers, so there was no backlog to drain. The producer rate
  now scales with group size.
* **Measurement:** one earlier 3-run failover batch contained a 2.3 s outlier;
  it did not reproduce in 6 runs (1.18–1.24 s) and was not explained.
* **Script:** `cluster.sh start` held its caller's pipe open (the broker
  inherited the script's stdout), so `scripts/cluster.sh start | tail` hung.
  Fixed by redirecting the process's file descriptors itself.
* **Demo race (not a bug):** a woken zombie consumer has a heartbeat and a
  commit pending and handles one first; if the heartbeat wins it rejoins before
  committing anything. `demo-fencing.sh` therefore repeats the freeze until a
  stale commit is refused (needed 3 attempts in the last run).
* **Earlier iteration:** the metadata-failover check assumed every partition was
  still at epoch 1; an earlier restarted broker had correctly lost its
  leaderships (new incarnation). The check compares epochs before and after.

## Limitations

* **Eager rebalancing:** a membership change stops every member briefly; sticky
  assignment limits what moves, but there is no incremental protocol.
* **Consumer throughput looks lower than before the storage rewrite:**
  2.64 M records/s (this run, 200 k records) against 3.2 M before. The two runs
  differ in size and the demo's smaller 50 k-record run gives 1.2 M, so this may
  be noise, but it was not isolated. Reads now verify a CRC per frame.
* **Static placement:** replicas are assigned round-robin at topic creation;
  no reassignment tool. No log compaction, transactions, TLS or auth.
* **One machine:** latencies and throughput are loopback numbers.
* **Docker files are untested** (no Docker here). The configs they use are
  exercised by the non-Docker scripts.
* **Metadata reads go to the Raft leader**; followers redirect.

## Layout

```
cmd/           broker metad producer consumer klctl verifier demo bench
internal/      raft meta storage broker client assignor rpc config logging
               metrics verify testcluster durable proto cluster
configs/       JSON configs (local + docker)       scripts/   cluster, demos, plots
docs/          ARCHITECTURE, REQUIREMENTS, report  results/   REPORT.md (demo)
experiments/   CSVs and graphs from bin/bench
```
