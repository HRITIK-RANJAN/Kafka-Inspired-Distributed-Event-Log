# Kafka-Inspired Event Log — Experiment Report

Generated 2026-12-07 19:44:10 by `cmd/demo`. Environment: broker fsync=off (replication-based durability), broker lease / timeout=800ms / 1200ms, brokers=3, consumer session=1500ms, cpus=10, go=go1.27.2, min.insync=2, os=darwin/arm64, ownership service=3-node Raft (fsync on), producer=idempotent (producer ids + sequence numbers), replication=3

| Scenario | Result | Checks | Time |
|---|---|---|---|
| [Keyed produce, replication, commit watermark, consumer group](#basic) | PASS | 9/9 | 1.0s |
| [Partition leader SIGKILLed under load, then restarted](#leader-failure) | PASS | 7/7 | 10.6s |
| [Frozen leader resumes after being replaced (no two active owners)](#zombie) | PASS | 6/6 | 7.1s |
| [Idempotent producer: resent batches are stored once, even across a leader crash](#idempotence) | PASS | 5/5 | 24.3s |
| [Consumer group: rebalancing, crash and restart, at-least-once](#consumer-groups) | PASS | 8/8 | 8.3s |
| [Partition assignment strategies: range, round-robin, sticky](#assignors) | PASS | 4/4 | 0.2s |
| [Bounded queues and backpressure](#backpressure) | PASS | 6/6 | 45.5s |
| [Segments, retention and recovery of a trimmed log](#retention) | PASS | 6/6 | 6.4s |
| [Network partitions: an isolated leader broker and an isolated Raft leader](#network-partition) | PASS | 8/8 | 12.5s |
| [Ownership-service (Raft) leader killed; full restart keeps committed offsets](#meta-failover) | PASS | 7/7 | 3.5s |
| [Throughput: acks, batching and broker fsync](#bench) | PASS | 7/7 | 20.4s |

<a id="basic"></a>
## Keyed produce, replication, commit watermark, consumer group — PASS

- ✅ topic created with 6 partitions × 3 replicas — `ok`
- ✅ partition leaders spread over the brokers — `map[1:2 2:2 3:2]`
- ✅ every record acknowledged (acks=all) — `50000 acks, 0 errors`
- ✅ every acknowledged record is below the HW at its acknowledged offset — `missing=0 wrongOffset=0`
- ✅ per-key order preserved within each partition — `violations=0`
- ✅ no duplicates without failures — `duplicates=0`
- ✅ all 3 replicas of every partition identical — `ok`
- ✅ consumer received every record once, in offset order per partition — `50000 records`
- ✅ committed offsets reached the end of every partition — `sum of committed offsets = 50000`

| Metric | Value |
|---|---|
| produce (2 producers, acks=all, batches ≤500) | 50000 records in 0.09s = 548828/s; send → ack p50 10.7 ms, p99 21.1 ms |
| consume (1 member, 6 partitions) | 1216360/s |

> Records are routed by FNV hash of the key, so one key always lands in one partition; each producer keeps one batch in flight per partition, so a key's records keep their order. Consumers only ever see records below the high watermark (on every in-sync replica).

<a id="leader-failure"></a>
## Partition leader SIGKILLed under load, then restarted — PASS

- ✅ ownership service elected a new in-sync leader with a higher epoch for every partition of the dead broker — `2 partitions moved in 1265 ms`
- ✅ no acknowledged record lost — `1892125 acks; missing=0 wrongOffset=0`
- ✅ records committed before the crash are byte-identical on the new leaders — `2/2 partitions' pre-crash committed prefixes verified`
- ✅ per-key order preserved — `violations=0`
- ✅ no duplicates: batches resent after the crash were recognised by producer id and sequence — `0 duplicates, 54 batches resent, 2 resends recognised by the leader`
- ✅ producers saw no errors (retries absorbed the failover) — `0 errors`
- ✅ restarted broker caught up; all replicas identical — `ok`

| Metric | Value |
|---|---|
| failure detected and leaders re-elected | 1265 ms after the kill (lease 800 ms, timeout 1200 ms) |
| longest produce pause on an affected partition | 1317 ms |
| longest pause where the dead broker was only a follower | 698 ms (HW waits until the ISR shrinks: lag.max 500 ms + one Raft commit) |
| retried batches / stored twice | 54 resent after the crash / 0 stored twice (idempotent producers) |
| acknowledged records | 1892125; send → ack p50 3.2 ms, p99 20.8 ms, max 1326 ms |
| restarted broker back in sync | 2643 ms after restart |

> Committed = below the HW = stored on every in-sync replica. Elections choose only ISR members, so the new leader has every committed record. A batch whose acknowledgement was lost in the crash is resent; every record carries its producer id and sequence and replicas copy whole batches, so the new leader recognises the resend and acknowledges it at the original offsets. See the `idempotence` scenario for the same crash without producer ids.

<a id="zombie"></a>
## Frozen leader resumes after being replaced (no two active owners) — PASS

- ✅ replaced while frozen (new leader, higher epoch) — `broker 1 epoch 1 → broker 2 epoch 2`
- ✅ resumed zombie refused a write right away — `got "LeaseExpired"`
- ✅ never two serving leaders for one partition — `max simultaneous serving leaders = 1 over 140 samples`
- ✅ no acknowledged record lost; per-key order kept — `576281 acks; missing=0 order=0 errors=0`
- ✅ zombie rejoined as follower and replicas converged — `ok`
- ✅ no duplicates despite the retries around the freeze — `0 duplicates`

> Two independent fences: the broker serves only while its lease (800 ms from the last successful heartbeat *sent*) is valid, and the ownership service waits 1200 ms after the last heartbeat it *received* before electing a replacement. Even if a lease were wrong, followers and AlterISR reject the old epoch, so the zombie could not advance its HW.

<a id="idempotence"></a>
## Idempotent producer: resent batches are stored once, even across a leader crash — PASS

- ✅ a batch sent twice is acknowledged twice but stored once, at the same offsets — `first base 0, resend base 0 (duplicate=true)`
- ✅ a sequence gap is refused — `got "OutOfOrderSequence"`
- ✅ after the leader crashed, the new leader still recognises the resend (state is rebuilt from the replicated log) — `base 0 duplicate=true err=<nil>`
- ✅ without producer ids the same resends are stored twice (at-least-once), still nothing lost — `1224251 acks, 69479 duplicates, 0 lost`
- ✅ idempotent producers: every lost acknowledgement was followed by a recognised resend; no duplicates, nothing lost, order kept — `1171094 acks, 0 duplicates, 0 lost, 1705 resends recognised`

| Metric | Value |
|---|---|
| duplicate batches suppressed by the brokers (all runs) | 2149 |

**20 % of produce acknowledgements lost for 5 s under 3 producers running flat out**

| producers | acknowledged | stored twice | lost | batches resent | resends recognised |
|---|---|---|---|---|---|
| without producer ids (at-least-once) | 1224251 | 69479 | 0 | 2121 | 0 |
| with producer ids (idempotent) | 1171094 | 0 | 0 | 2145 | 1705 |

> Idempotence needs two things. Every record carries its producer id and sequence, so a leader can tell a resend from a new batch; and replicas copy only whole batches, so a replica that becomes leader holds either all of a batch or none of it. Losing an acknowledgement (here injected with `klctl loseacks`) is how a crash, a timeout or a dropped connection makes a producer resend a batch that is already stored. The leader-failure scenario shows the same thing during a real SIGKILL of a leader.

<a id="consumer-groups"></a>
## Consumer group: rebalancing, crash and restart, at-least-once — PASS

- ✅ 3 members, 2 partitions each — `assignment map[c1:[0 1] c2:[2 3] c3:[4 5]]`
- ✅ killed member removed after session timeout; partitions reassigned to the 2 survivors — `generation 3 → 4, assignment map[c1:[0 1 2] c3:[3 4 5]]`
- ✅ c2's partitions make progress again under new owners — `partitions [2 3]`
- ✅ joining member gets a balanced share — `assignment map[c1:[0 1] c3:[2 3] c4:[4 5]]`
- ✅ c5 crashed abruptly after processing 3000 records (work since its last commit is re-delivered)
- ✅ group committed up to the end of every partition — `HW map[0:11578 1:6174 2:6174 3:5404 4:5403 5:11578]`
- ✅ at-least-once: every record in the log was processed by some member — `46311 records, 0 never processed, 0 producer errors`
- ✅ committed offsets never ahead of the log — `offsets map[0:11578 1:6174 2:6174 3:5404 4:5403 5:11578]`

| Metric | Value |
|---|---|
| records | 46311 acknowledged, 46311 in the log, 47657 processed in total |
| re-deliveries (duplicates) | 1346 (2.9 %): records processed but not committed before a crash or a revocation |
| kill → member removed and partitions reassigned | 1431 ms (session timeout 1500 ms) |
| kill → its partitions consuming again | 1713 ms |
| join → balanced assignment | 30 ms |

> Each membership change starts a new generation (a Raft entry); commits from an older generation, or for partitions a member no longer owns, are rejected. A member commits only after flushing its output, so re-delivery is possible (records processed after the last commit) but skipping is not. c5 is the textbook case: 3000 records processed and recorded, none committed, so its successors process them again.

<a id="assignors"></a>
## Partition assignment strategies: range, round-robin, sticky — PASS

- ✅ range: every partition owned exactly once and sizes differ by at most 1 at every step — `12 partitions assigned`
- ✅ roundrobin: every partition owned exactly once and sizes differ by at most 1 at every step — `12 partitions assigned`
- ✅ sticky: every partition owned exactly once and sizes differ by at most 1 at every step — `12 partitions assigned`
- ✅ sticky moves strictly fewer partitions than range and round-robin — `range 22, round-robin 32, sticky 16`

| Metric | Value |
|---|---|
| partitions moved over the whole sequence | range 22, round-robin 32, sticky 16 |

**Partitions that change owner (12 partitions)**

| strategy | 1→2 members | 2→3 | 3→4 | 4→3 (one leaves) | total moved | balanced at every step |
|---|---|---|---|---|---|---|
| range | 6 | 6 | 6 | 4 | 22 | true |
| roundrobin | 6 | 8 | 9 | 9 | 32 | true |
| sticky | 6 | 4 | 3 | 3 | 16 | true |

> Every membership change starts a new generation, so every commit from the previous generation is refused; but a consumer that keeps a partition across the change keeps its position and continues there. Fewer moved partitions means fewer consumers that have to start over from a committed offset (and re-process what they had read since the last commit). Sticky keeps what balance allows; a leave moves exactly the leaver's partitions.

<a id="backpressure"></a>
## Bounded queues and backpressure — PASS

- ✅ with the bound, no leader ever ran more than the limit + one batch ahead of its HW — `max uncommitted 3000 (limit 3000, batches ≤ 500)`
- ✅ producers were told to back off (Backpressure answers), waited, and carried on — `826 backpressure waits, 0 producer errors`
- ✅ backpressure lost and duplicated nothing — `1554376 acks, lost=0 duplicates=0 order=0`
- ✅ without the bound the uncommitted tail grows far beyond it (control run) — `2030272 uncommitted records vs 3000`
- ✅ consumer with -max-unacked 500 never had more than 500 delivered-but-uncommitted records on a partition — `max 500 (cap 500)`
- ✅ the same consumer without the cap lets the window grow past it — `max 2934`

| Metric | Value |
|---|---|
| slow consumer (300 µs per record, commits every 2 s) | largest delivered-but-uncommitted window: 2934 without a cap, 500 with -max-unacked 500 |

**One follower frozen for 4 s under 2 acks=1 producers running flat out (2 partitions × 3 replicas)**

| leader limit | max uncommitted (LEO − HW) | backpressure answers | producer waits | acknowledged | lost |
|---|---|---|---|---|---|
| 3000 | 3000 | 826 | 826 | 1554376 | 0 |
| unbounded | 2030272 | 0 | 0 | 7217575 | 0 |

> acks=all producers wait for the HW, so their uncommitted tail is already bounded by their one in-flight batch per partition; acks=1 producers do not wait, so a stalled ISR lets the tail grow until the leader says no. The leader refuses new batches once LEO − HW reaches its limit, answering Backpressure with a retry hint; the producer waits that long and resends the same batch (same sequence numbers, so no duplicate), and its own bounded per-partition queue blocks the sender when a partition cannot keep up. In the control run the same freeze lets the uncommitted tail grow until the follower returns. The consumer cap bounds how much work a crash can force the next owner to redo.

<a id="retention"></a>
## Segments, retention and recovery of a trimmed log — PASS

- ✅ 400 000 records acknowledged — `400000 acks, 0 errors`
- ✅ replicas converged (compared from the highest log start) — `ok`
- ✅ every replica rolled segments and deleted the oldest ones (log start > 0) — `9 replicas inspected`
- ✅ every replica's log is within the byte limit (+ one segment) — `limit 400000 + segment 65536; largest log has 6 segments`
- ✅ a group that starts behind the log start is moved to the earliest retained record and reads everything after it — `processed 16160 distinct offsets, retained 16160`
- ✅ a restarted broker recovers its trimmed log and converges with the others — `ok`

| Metric | Value |
|---|---|
| data written vs kept on disk | ≈ 26.7 MB written per replica-set × 3 replicas; 3.24 MB kept in total (limit 400 KB per replica) |
| segments deleted (all brokers) | 776 |

**Replicas after retention**

| replica | log start | LEO | segments | bytes |
|---|---|---|---|---|
| ret-0@broker1 | 142493 | 148000 | 6 | 367789 |
| ret-0@broker2 | 142493 | 148000 | 6 | 367789 |
| ret-0@broker3 | 142493 | 148000 | 6 | 367789 |
| ret-1@broker1 | 110723 | 116000 | 6 | 352835 |
| ret-1@broker2 | 110723 | 116000 | 6 | 352835 |
| ret-1@broker3 | 110723 | 116000 | 6 | 352835 |
| ret-2@broker1 | 130624 | 136000 | 6 | 358934 |
| ret-2@broker2 | 130624 | 136000 | 6 | 358934 |
| ret-2@broker3 | 130624 | 136000 | 6 | 358934 |

> Records are framed with a CRC, so recovery after a crash keeps everything up to the first torn frame. The log is a directory of segments with a sparse index (one entry per 4 KB); retention deletes whole oldest segments only, never the active one and never anything at or above the high watermark, so only committed data is ever removed. A follower that fell behind the leader's log start resets to it (integration test `TestFollowerBehindRetentionResetsAndConverges`).

<a id="network-partition"></a>
## Network partitions: an isolated leader broker and an isolated Raft leader — PASS

- ✅ isolated leader broker was replaced by in-sync followers — `2 partitions moved in 1325 ms`
- ✅ the isolated broker, still running, let its lease expire and stopped serving as leader — `leaseValid=false`
- ✅ the majority elected a new Raft leader in a higher term — `node 1 term 1 → node 3 term 2 in 253 ms`
- ✅ the isolated Raft leader stepped down (CheckQuorum) — `role "candidate"`
- ✅ after healing it rejoined as a follower in the new term and caught up
- ✅ never two serving leaders for one partition — `max 1 over 462 samples`
- ✅ no acknowledged record lost, none stored twice, per-key order kept — `87204 acks; lost=0 duplicates=0 order=0 errors=0`
- ✅ after healing, replicas converged — `ok`

| Metric | Value |
|---|---|
| isolated leader broker → replaced | 1325 ms |
| longest produce pause on its partitions | 1520 ms |
| healed broker back as follower | 7515 ms after healing |
| isolated Raft leader → new leader | 253 ms |

> Isolation is software fault injection (klctl isolate): the process keeps running, its outgoing calls fail and its incoming connections are closed, like a cut network cable. That is different from SIGKILL (the process is gone) and SIGSTOP (it cannot even run). A broker that cannot reach the ownership service lets its lease expire and stops leading before the service elects a replacement; an isolated Raft leader steps down when it loses contact with a majority.

<a id="meta-failover"></a>
## Ownership-service (Raft) leader killed; full restart keeps committed offsets — PASS

- ✅ a new Raft leader was elected with a higher term — `node 3 term 8 → node 1 term 9 in 186 ms`
- ✅ brokers kept their leases: producing never failed — `596655 acks, 0 errors`
- ✅ no partition changed leader because of the metadata failover
- ✅ metadata writes work under the new leader — `ok`
- ✅ restarted node rejoined as follower and caught up
- ✅ committed consumer offsets identical after restarting all 3 nodes — `map[0:11578 1:6174 2:6174 3:5404 4:5403 5:11578]`
- ✅ cluster healthy again after the full restart — `ok`

| Metric | Value |
|---|---|
| Raft leader election after SIGKILL | 186 ms (election timeout 150–300 ms) |
| longest produce pause during the metadata failover | 8 ms |
| full restart → metadata served again | 259 ms |

> The data path does not go through the ownership service: brokers only need a heartbeat to succeed within their 800 ms lease. A Raft election takes well under that, so a metadata failover is invisible to producers. A new metadata leader restarts every liveness timer, so it does not mistake the election gap for broker failures.

<a id="bench"></a>
## Throughput: acks, batching and broker fsync — PASS

- ✅ acks=all, batch ≤500 (idempotent, the default): no failures — `0 failed`
- ✅ acks=1, batch ≤500: no failures — `0 failed`
- ✅ acks=all, batch ≤500, no producer ids: no failures — `0 failed`
- ✅ acks=all, batch 1: no failures — `0 failed`
- ✅ acks=all, batch ≤500, broker fsync inline: no failures — `0 failed`
- ✅ acks=all, batch ≤500, broker fsync group: no failures — `0 failed`
- ✅ acks=all, batch ≤2000, broker fsync group: no failures — `0 failed`

| Metric | Value |
|---|---|
| consumer throughput (1 member, 6 partitions) | 2639824/s |

**1 producer, 200 000 records of ~20 bytes, 6 partitions × 3 replicas**

| config | records/s | send → ack p50 | p99 |
|---|---|---|---|
| acks=all, batch ≤500 (idempotent, the default) | 502444/s | 6.0 ms | 14.8 ms |
| acks=1, batch ≤500 | 751297/s | 2.8 ms | 7.6 ms |
| acks=all, batch ≤500, no producer ids | 708999/s | 4.0 ms | 16.0 ms |
| acks=all, batch 1 | 22062/s | 0.8 ms | 2.1 ms |
| acks=all, batch ≤500, broker fsync inline | 57201/s | 82.5 ms | 164.8 ms |
| acks=all, batch ≤500, broker fsync group | 65940/s | 70.9 ms | 137.8 ms |
| acks=all, batch ≤2000, broker fsync group | 85776/s | 54.9 ms | 101.9 ms |
