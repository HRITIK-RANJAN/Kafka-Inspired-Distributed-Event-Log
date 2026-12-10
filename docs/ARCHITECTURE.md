# Architecture

![architecture](architecture.png)

Three kinds of process, all Go standard library, talking length-prefixed JSON
over TCP (`internal/rpc`):

| Process | Count | Owns |
|---|---|---|
| `metad` – ownership service | 3 (one Raft group) | Who leads each partition, at which epoch, with which ISR; consumer-group generations, assignments and committed offsets |
| `broker` | 3+ | Partition replicas on disk; serves produce/fetch for the partitions it leads; follows the others |
| clients (`producer`, `consumer`, `klctl`, `verifier`) | any | Routing by key, retries, idempotence state, group membership |

Brokers never decide anything about ownership themselves. They heartbeat to the
ownership service, learn the current metadata from the reply, and obey it.

## 1. Packages

| Package | Responsibility |
|---|---|
| `internal/raft` | Raft: election, replication, persistence, CheckQuorum, group commit (reused from project 34) |
| `internal/meta` | `fsm.go`: pure ownership state machine (`Apply(command)`), unit-tested without any network. `server.go`: Raft-backed server, broker leases, consumer sessions, failure detection |
| `internal/storage` | Partition log: segments, sparse index, CRC frames, torn-tail repair, leader-epoch checkpoint, producer table, truncate/reset, retention |
| `internal/broker` | `broker.go`: lease, metadata, maintenance loop, metrics. `partition.go`: leader produce/HW/ISR, follower fetch/truncate, backpressure |
| `internal/client` | Ownership-service client, producer (batching, idempotence, backpressure), consumer-group member, admin |
| `internal/assignor` | Range, round-robin and sticky partition assignors (pure functions) |
| `internal/rpc` | Transport plus software fault injection (isolate, delay, drop, lose-ack) |
| `internal/config`, `internal/logging`, `internal/metrics` | JSON config with flag overrides; `slog` JSON logs; `/metrics` counters |
| `internal/verify` | Checks acknowledged records against the log and the consumers' outputs |
| `internal/testcluster` | In-process cluster used by the integration tests |
| `internal/durable` | Batched flusher for `-fsync` mode |

## 2. The partition log (`internal/storage`)

A partition is a directory of **segments**: `00000000000000000000.log` named by
the base offset of its first record, with a sparse index file beside it (one
entry per 4 KB).

* **Frames.** Every record is a binary frame: length, CRC-32 (IEEE), offset, leader
  epoch, timestamp, producer id, sequence, flags, key, value. Recovery scans only the
  newest segment, keeps everything up to the first torn or corrupt frame and
  truncates there. Older segments are trusted through their index; a missing or
  damaged index is rebuilt by scanning.
* **Rolling.** The active segment is closed and a new one started at
  `-segment-bytes` (default 64 MiB).
* **Epoch checkpoint.** `epochs.json` maps *leader epoch → first offset written
  under it*. It answers "where does epoch e end?" for follower truncation
  (§4).
* **Producer table.** Producer id → last sequence and last offset. It is not
  stored separately: it is rebuilt from the records themselves on open, so a
  replica that becomes leader already knows every producer's position.
* **Retention.** `EnforceRetention(now, safe)` deletes whole oldest segments
  while the log exceeds `-retention-bytes` or a segment is older than
  `-retention-time`. It never deletes the active segment and never anything at
  or above `safe` (the high watermark), so only committed data is removed. The
  new *log start offset* is the base offset of the oldest remaining segment.
* **Reset.** A follower whose next offset is below the leader's log start cannot
  catch up by fetching; it discards its log and restarts at the leader's start.

## 3. Replication and the commit point

Followers **pull**: a fetch carries the follower's next offset and the leader
epoch it believes in. The fetch is also its progress report.

```
leader LEO         = next offset to write
follower LEO[r]    = reported by r's last fetch
HW                 = min(LEO of every replica in the ISR)    (never decreases within an epoch)
consumers read     < HW
acks=all           = acknowledged once HW > the batch's last offset
```

* **ISR.** A follower that has not caught up within `-lag-max` (500 ms) is
  removed by the leader through `AlterISR`, a Raft entry carrying the leader's
  epoch. It rejoins after catching up. `min.insync = 2`: with fewer ISR members
  `acks=all` produces fail with `NotEnoughReplicas`.
* **HW checkpoint.** The HW is written to a file by the maintenance loop and
  reloaded on restart, so a restarted broker does not serve less than it
  committed.
* **Backpressure.** The leader refuses a produce when `LEO − HW` would exceed
  `-max-uncommitted`. The answer is `Backpressure` with a retry hint; the
  producer waits and resends the same batch (same sequence numbers).

## 4. Surviving a leader change

Three independent fences keep two brokers from both acting as leader:

1. **Only Raft decides.** An election is a Raft entry conditional on the
   partition's current epoch; a duplicate or late decision is rejected. Only ISR
   members are eligible. With no ISR member alive the partition goes offline
   rather than lose committed data.
2. **Leases.** A broker serves as leader only within `lease` (800 ms) of its last
   successful heartbeat *send*. The ownership service waits `broker-timeout`
   (1200 ms) after the last heartbeat it *received*. The old leader has always
   stopped before the new one starts.
3. **Epochs.** Fetches, `EpochEnd` queries and `AlterISR` carry the epoch and are
   rejected when stale. A zombie that ignored its lease still could not advance
   its HW because no follower fetches from it.

A broker that restarts registers with a new **incarnation**; the state machine
moves its leaderships away at once, so it never returns as a leader with lost
replication state.

**Follower truncation (KIP-101).** After a leader change a follower may hold
records the new leader never had. It asks the leader `EpochEnd(e)` for its own
last epoch *e*, truncates its log to the returned end offset, and repeats until
the epochs agree. (Truncating to the follower's own HW instead can lose
committed data, because a follower's HW lags the leader's.)

## 4a. Idempotent producers

A producer keeps one random 62-bit producer id and a sequence counter **per
partition** (so each partition's stream is a strict `+1` sequence, and there is
nothing to coordinate). Every record carries `(pid, sequence)`. If a batch ends
in an error after which it may or may not be stored, the producer continues
under a fresh pid rather than guess.

* The leader keeps the last sequence per pid (rebuilt from the log). A batch
  that starts at `last + 1` is appended; one that starts at or below the last
  stored sequence is a **duplicate**: it is not stored again and is
  acknowledged at the *original* offsets; a gap is refused with
  `OutOfOrderSequence`.
* Followers copy **whole batches** (the last record of a batch has a `Last`
  flag and the fetch response never splits a batch), so a replica that is
  elected leader holds all of a batch or none of it, and can recognise a resend
  after the failover.
* Switch off with `producer -idempotent=false` to see at-least-once duplicates.

## 5. The ownership service (`internal/meta`)

One Raft log; `fsm.go` is a pure function from (state, command) to state:

| Command | Effect |
|---|---|
| `RegisterBroker` | records the incarnation; moves leaderships of a restarted broker |
| `CreateTopic` | spreads replicas round-robin, first replica leads |
| `Elect(tp, expectedEpoch, dead)` | new leader from the ISR, epoch + 1, rejected if the epoch moved |
| `AlterISR(tp, epoch, isr)` | shrink or grow the ISR; stale epochs rejected |
| `JoinGroup` / `LeaveGroup` | new generation + assignment through the group's assignor |
| `Commit(group, generation, member, offsets)` | stored only if generation and ownership match |

Failure detection runs on the Raft leader only: no broker heartbeat for
`broker-timeout` → `Elect` for each partition it led; no consumer heartbeat for
`session-timeout` (1.5 s) → `LeaveGroup`. Because it is Raft-replicated, the
decision survives a metadata-leader crash; a new leader re-arms its timers
from "now", so detection is delayed by at most one timeout, never wrong.

## 6. Consumer groups

* A member joins, receives a **generation** and an **assignment**, and then
  heartbeats. Every membership change starts a new generation (a Raft entry).
* **Assignors** (`internal/assignor`): *range* (contiguous blocks), *round-robin*
  (deal one by one), *sticky* (keep as many existing assignments as balance
  allows). The group's assignor is chosen by the member that creates the group
  (`-assignor`).
* **Commits** carry the generation; commits from an older generation or for a
  partition the member does not own are rejected (`IllegalGeneration`,
  `NotAssigned`). The consumer flushes its output *before* committing, so a
  crash re-delivers but never skips: at-least-once.
* **Flow control.** `-max-unacked N` stops fetching a partition once N records
  are delivered but not yet committed.
* **Rebalancing is eager**: on a change the member stops, takes the new
  assignment and resumes each partition from its committed offset (or, when the
  partition stayed with it, from where it was). Sticky assignment keeps most
  partitions where they were.
* A consumer fetching below the log start (retention deleted its position) is
  served from the earliest retained record; a *follower* in that position
  instead resets its log to the leader's log start (§2). A fetch beyond the
  leader's end is `OffsetOutOfRange`.

## 7. Failure injection

`klctl isolate|heal|delay|drop|loseacks <addr>` sets a fault on a running
process through its RPC server (`internal/rpc/faults.go`): isolation drops all
traffic in and out; `loseacks N` processes N % of requests but discards the
reply. SIGKILL, SIGSTOP and SIGCONT are used for crashes and freezes; the demo
and scripts combine both.

## 8. Observability

* **Logs.** `log/slog`, one JSON object per line (`-log-format text` for humans):
  elections, lease changes, ISR changes, truncations, retention deletions.
* **Metrics.** `GET http://<addr>/metrics` (same port as the RPC server) returns
  JSON counters and gauges: produces, duplicates suppressed, backpressure
  rejections, fenced commits, segments deleted, per-partition LEO/HW/log start,
  leader state, lease validity. `klctl metrics <addr>` prints them.
* **Status.** `klctl status`, `klctl metadata`, `klctl group`, `klctl lag`,
  `klctl meta-status`.

## 9. Configuration

Each binary takes `-config file.json`; flags override it. `configs/` has the
local three-node layout, `configs/docker/` the one for `docker-compose.yml`.
