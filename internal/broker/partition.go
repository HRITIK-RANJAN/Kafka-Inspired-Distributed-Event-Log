package broker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
	"kafkalog/internal/storage"
)

// partition is this broker's replica of one partition. Its role (leader,
// follower, offline) and epoch come only from metadata committed by the
// ownership service.
type partition struct {
	b   *Broker
	tp  proto.TP
	dir string

	mu       sync.Mutex
	cond     *sync.Cond // signalled on append, HW change and role change
	log      *storage.Log
	role     string
	epoch    uint64
	leaderID int
	isr      []int
	hw       int64 // high watermark: records below it are on every in-sync replica
	durable  int64 // leader: records below this are on our own disk (== LEO without fsync)
	hwSaved  int64 // last high watermark written to the checkpoint file

	// leader state, reset on every epoch
	fetched    map[int]int64     // follower -> offset of its last fetch (it has everything below)
	caughtUp   map[int]time.Time // follower -> last time it had fetched up to our LEO
	isrPending bool
}

const (
	roleLeader   = "leader"
	roleFollower = "follower"
	roleOffline  = "offline"
)

// update applies committed metadata for this partition.
func (p *partition) update(md proto.Partition) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if md.Epoch < p.epoch {
		return // stale metadata
	}
	if md.Epoch == p.epoch {
		p.isr = slices.Clone(md.ISR) // only the ISR can change within an epoch
		p.advanceHWLocked()
		return
	}
	p.b.counters.Inc("epoch_changes")
	p.epoch, p.leaderID, p.isr = md.Epoch, md.Leader, slices.Clone(md.ISR)
	p.fetched, p.caughtUp, p.isrPending = map[int]int64{}, map[int]time.Time{}, false
	switch md.Leader {
	case p.b.cfg.ID:
		p.role = roleLeader
		// What we copied as a follower may still be on its way to disk; count
		// it as ours only after a flush (asynchronously: never unlock mid-update).
		p.durable = 0
		go func(epoch uint64, upto int64) {
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.epoch == epoch {
				_ = p.persistLocked(upto)
			}
		}(md.Epoch, p.log.LEO())
		now := time.Now()
		for _, r := range p.isr {
			p.caughtUp[r] = now
		}
		go p.leaderDuties(md.Epoch)
	case -1:
		p.role = roleOffline
	default:
		p.role = roleFollower
		go p.follow(md.Epoch, md.Leader)
	}
	p.b.logf("%s: %s at epoch %d (leader %d, isr %v, LEO %d, HW %d)", p.tp, p.role, p.epoch, p.leaderID, p.isr, p.log.LEO(), p.hw)
	p.cond.Broadcast()
}

// ---------------------------------------------------------------- leader side

// checkLeaderLocked verifies that this replica may act as leader right now:
// right role, right epoch (for replica requests), and a valid lease.
func (p *partition) checkLeaderLocked(epoch uint64) error {
	if p.role != roleLeader {
		return &rpc.Error{Code: proto.ErrNotLeader, Hint: p.b.brokerAddr(p.leaderID)}
	}
	if epoch != 0 && epoch != p.epoch {
		return rpc.Errorf(proto.ErrStaleEpoch, "leader epoch is %d, request has %d", p.epoch, epoch)
	}
	if !p.b.leaseValid() {
		return rpc.Errorf(proto.ErrLeaseExpired, "broker %d cannot reach the ownership service", p.b.cfg.ID)
	}
	return nil
}

// produce appends a batch and, for acks=all, waits until it is committed.
//
// Idempotent producers (ProducerID != 0) are checked against the producer
// table, which every replica derives from its own log: a batch whose
// sequences are already stored is acknowledged at its original offsets
// without being appended again, even if it was first written to a previous
// leader.
func (p *partition) produce(ctx context.Context, req *proto.ProduceReq) (*proto.ProduceResp, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.checkLeaderLocked(0); err != nil {
		return nil, err
	}
	n := int64(len(req.Records))
	if n == 0 {
		return nil, rpc.Errorf("BadRequest", "empty batch")
	}
	p.b.counters.Inc("produce_requests")
	if req.Acks == -1 && len(p.isr) < p.b.cfg.MinISR {
		return nil, rpc.Errorf(proto.ErrNotEnoughReplicas, "ISR %v below min.insync %d", p.isr, p.b.cfg.MinISR)
	}
	var base, last int64
	dup := false
	if req.ProducerID != 0 {
		if st, ok := p.log.Producer(req.ProducerID); ok {
			switch end := req.BaseSeq + n - 1; {
			case req.BaseSeq == st.LastSeq+1: // the next batch: append it
			case end == st.LastSeq: // exactly the producer's latest batch, sent again
				dup, base, last = true, st.LastOffset-(n-1), st.LastOffset
			case end < st.LastSeq: // an older batch (a stale duplicate): acknowledged by an earlier reply
				p.b.counters.Inc("duplicate_batches")
				return &proto.ProduceResp{BaseOffset: -1, Duplicate: true}, nil
			default:
				return nil, rpc.Errorf(proto.ErrOutOfOrderSeq, "producer %d: batch starts at sequence %d, last stored is %d", req.ProducerID, req.BaseSeq, st.LastSeq)
			}
		}
	}
	if dup {
		p.b.counters.Inc("duplicate_batches")
	} else {
		// Bounded uncommitted tail: refuse instead of buffering without limit.
		if u := p.log.LEO() - p.hw; u >= p.b.cfg.MaxUncommitted {
			p.b.counters.Inc("backpressure_rejections")
			return nil, &rpc.Error{Code: proto.ErrBackpressure, Msg: fmt.Sprintf("%d uncommitted records (limit %d)", u, p.b.cfg.MaxUncommitted),
				RetryMs: int(min(200, max(10, u/p.b.cfg.MaxUncommitted*20)))}
		}
		var err error
		if base, err = p.log.Append(p.epoch, req.ProducerID, req.BaseSeq, req.Records); err != nil {
			return nil, err
		}
		last = base + n - 1
		p.b.counters.Add("produce_records", n)
		p.cond.Broadcast() // wake followers waiting in fetch: replication overlaps our fsync
		if err := p.persistLocked(last + 1); err != nil {
			return nil, err
		}
	}
	if req.Acks != -1 {
		return &proto.ProduceResp{BaseOffset: base, Duplicate: dup}, nil
	}
	epoch := p.epoch
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	p.waitLocked(ctx, timeout, func() bool { return p.hw > last || p.epoch != epoch })
	switch {
	case p.epoch != epoch:
		return nil, &rpc.Error{Code: proto.ErrNotLeader, Msg: "leadership changed before commit", Hint: p.b.brokerAddr(p.leaderID)}
	case p.hw > last:
		return &proto.ProduceResp{BaseOffset: base, Duplicate: dup}, nil
	}
	return nil, rpc.Errorf(proto.ErrTimeout, "offsets %d..%d not committed (HW %d, ISR %v)", base, last, p.hw, p.isr)
}

// fetch serves consumers (below HW only) and followers (who also report
// their progress, which moves the HW and the ISR).
func (p *partition) fetch(ctx context.Context, req *proto.FetchReq) (*proto.FetchResp, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.checkLeaderLocked(req.Epoch); err != nil {
		return nil, err
	}
	replica := req.ReplicaID != 0
	if req.Offset > p.log.LEO() || req.Offset < 0 {
		return nil, rpc.Errorf(proto.ErrOutOfRange, "offset %d, LEO %d", req.Offset, p.log.LEO())
	}
	offset := req.Offset
	if start := p.log.LogStart(); offset < start {
		if replica {
			// The follower needs records retention already deleted: it must
			// reset to our log start (see truncateToLeader).
			return nil, rpc.Errorf(proto.ErrOutOfRange, "offset %d is before the log start %d", offset, start)
		}
		offset = start // a consumer that fell behind retention restarts at the earliest record
	}
	wait := time.Duration(req.WaitMs) * time.Millisecond
	epoch := p.epoch
	upto := func() int64 { return p.hw }
	if replica {
		p.recordFollowerLocked(req.ReplicaID, offset)
		upto = p.log.LEO
	}
	p.waitLocked(ctx, wait, func() bool { return offset < upto() || p.epoch != epoch || p.role != roleLeader })
	if p.epoch != epoch || p.role != roleLeader {
		return nil, rpc.Errorf(proto.ErrStaleEpoch, "leadership changed")
	}
	recs, err := p.log.Read(offset, upto(), max(1, req.MaxRecords))
	if err != nil {
		return nil, err
	}
	if replica && len(recs) > 0 && !recs[len(recs)-1].Last {
		// Replicas copy whole producer batches, so a retried idempotent batch
		// can always be recognised exactly on a future leader.
		tail, err := p.log.Read(recs[len(recs)-1].Offset+1, upto(), 100_000)
		if err != nil {
			return nil, err
		}
		for _, r := range tail {
			recs = append(recs, r)
			if r.Last {
				break
			}
		}
	}
	p.b.counters.Inc("fetch_requests")
	p.b.counters.Add("fetched_records", int64(len(recs)))
	return &proto.FetchResp{Records: recs, HW: p.hw, LEO: p.log.LEO(), LogStart: p.log.LogStart()}, nil
}

func (p *partition) recordFollowerLocked(r int, offset int64) {
	p.fetched[r] = offset
	if offset >= p.log.LEO() {
		p.caughtUp[r] = time.Now()
	}
	// A follower rejoins the ISR once it has everything committed and every
	// record of the current epoch so far.
	if !slices.Contains(p.isr, r) && !p.isrPending && offset >= p.hw && offset >= p.log.EpochStartOffset(p.epoch) {
		p.alterISRLocked(append(slices.Clone(p.isr), r))
	}
	p.advanceHWLocked()
}

// persistLocked makes records below upto durable on this replica and then
// counts them in the leader's own durable offset.
//
// Group commit (default with fsync): the lock is released during the flush,
// so other produce requests and follower fetches proceed, and the shared
// flusher makes many partitions' files durable with one device flush.
// Inline (baseline): fsync while holding the lock.
func (p *partition) persistLocked(upto int64) error {
	switch {
	case !p.b.cfg.Fsync:
	case p.b.flusher == nil:
		if err := p.log.Sync(); err != nil {
			return err
		}
	default:
		f := p.log.File()
		p.mu.Unlock()
		err := p.b.flusher.Sync(f)
		p.mu.Lock()
		if err != nil {
			return err
		}
	}
	if upto > p.durable {
		p.durable = min(upto, p.log.LEO())
		p.advanceHWLocked()
	}
	return nil
}

// advanceHWLocked moves the HW to the lowest log end among in-sync replicas,
// counting our own copy only once it is durable. Followers that have not
// fetched yet in this epoch hold it where it is.
func (p *partition) advanceHWLocked() {
	if p.role != roleLeader {
		return
	}
	hw := p.log.LEO()
	if p.b.cfg.Fsync {
		hw = min(hw, p.durable)
	}
	for _, r := range p.isr {
		if r == p.b.cfg.ID {
			continue
		}
		f, ok := p.fetched[r]
		if !ok {
			return
		}
		hw = min(hw, f)
	}
	if hw > p.hw {
		p.hw = hw
		p.cond.Broadcast()
	}
}

// leaderDuties shrinks the ISR when a follower stops keeping up.
func (p *partition) leaderDuties(epoch uint64) {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for range t.C {
		p.mu.Lock()
		if p.epoch != epoch || p.role != roleLeader || p.b.stopped() {
			p.mu.Unlock()
			return
		}
		if !p.isrPending {
			keep := slices.DeleteFunc(slices.Clone(p.isr), func(r int) bool {
				return r != p.b.cfg.ID && time.Since(p.caughtUp[r]) > p.b.cfg.LagMax
			})
			if len(keep) < len(p.isr) {
				p.alterISRLocked(keep)
			}
		}
		p.mu.Unlock()
	}
}

// alterISRLocked asks the ownership service to change the ISR. The local ISR
// changes only once the change is committed there, so the ISR the HW is
// computed over is never smaller than the one an election would use.
func (p *partition) alterISRLocked(isr []int) {
	p.isrPending = true
	epoch := p.epoch
	slices.Sort(isr)
	go func() {
		var np proto.Partition
		err := p.b.meta.CallT("/broker/alter-isr", 2*time.Second,
			&proto.AlterISRReq{TP: p.tp, Leader: p.b.cfg.ID, Epoch: epoch, ISR: isr}, &np)
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.epoch != epoch {
			return
		}
		p.isrPending = false
		if err != nil {
			p.b.logf("%s: alter ISR to %v failed: %v", p.tp, isr, err)
			return
		}
		p.b.logf("%s: ISR %v → %v", p.tp, p.isr, np.ISR)
		switch {
		case len(np.ISR) < len(p.isr):
			p.b.counters.Inc("isr_shrinks")
		case len(np.ISR) > len(p.isr):
			p.b.counters.Inc("isr_expands")
		}
		p.isr = np.ISR
		p.advanceHWLocked()
	}()
}

func (p *partition) epochEnd(req *proto.EpochEndReq) (*proto.EpochEndResp, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.checkLeaderLocked(req.LeaderEpoch); err != nil {
		return nil, err
	}
	e, end := p.log.EndOffsetFor(req.Epoch)
	return &proto.EpochEndResp{Epoch: e, EndOffset: end, LogStart: p.log.LogStart()}, nil
}

// ---------------------------------------------------------------- follower side

// follow replicates from the leader for one epoch: first truncate any
// divergent tail, then fetch continuously.
func (p *partition) follow(epoch uint64, leader int) {
	for p.current(epoch) {
		if p.truncateToLeader(epoch, leader) {
			p.fetchLoop(epoch, leader)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (p *partition) current(epoch uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epoch == epoch && p.role == roleFollower && !p.b.stopped()
}

// truncateToLeader removes records the leader does not have, using leader
// epochs rather than the HW (which can lag and would lose committed data, as
// in Kafka's KIP-101). Repeats until our last epoch matches the leader's log.
func (p *partition) truncateToLeader(epoch uint64, leader int) bool {
	for {
		p.mu.Lock()
		if p.epoch != epoch {
			p.mu.Unlock()
			return false
		}
		last, leo := p.log.LastEpoch(), p.log.LEO()
		p.mu.Unlock()
		var resp proto.EpochEndResp
		err := rpc.CallT(p.b.brokerAddr(leader), "/epoch-end", time.Second,
			&proto.EpochEndReq{TP: p.tp, Epoch: last, LeaderEpoch: epoch}, &resp)
		if err != nil {
			return false
		}
		p.mu.Lock()
		if p.epoch != epoch {
			p.mu.Unlock()
			return false
		}
		if resp.LogStart > leo {
			// Retention on the leader deleted records we have not copied yet:
			// start over at the leader's log start.
			p.b.logf("%s: leader %d log starts at %d, past our end %d: resetting", p.tp, leader, resp.LogStart, leo)
			if err := p.log.Reset(resp.LogStart); err != nil {
				p.mu.Unlock()
				return false
			}
			p.hw = min(p.hw, resp.LogStart)
			p.mu.Unlock()
			return true
		}
		if leo == 0 {
			p.mu.Unlock()
			return true
		}
		if to := min(resp.EndOffset, leo); to < leo {
			p.b.logf("%s: truncating %d → %d (our epoch %d ends at %d on leader %d)", p.tp, leo, to, last, resp.EndOffset, leader)
			if err := p.log.Truncate(to); err != nil {
				p.mu.Unlock()
				return false
			}
			p.hw = min(p.hw, to)
			p.b.counters.Inc("log_truncations")
		}
		done := resp.Epoch == last
		p.mu.Unlock()
		if done {
			return true
		}
	}
}

func (p *partition) fetchLoop(epoch uint64, leader int) {
	for p.current(epoch) {
		p.mu.Lock()
		from := p.log.LEO()
		p.mu.Unlock()
		var resp proto.FetchResp
		err := rpc.CallT(p.b.brokerAddr(leader), "/fetch", 2*time.Second, &proto.FetchReq{
			TP: p.tp, Offset: from, MaxRecords: 2000, WaitMs: 200, ReplicaID: p.b.cfg.ID, Epoch: epoch,
		}, &resp)
		if err != nil {
			if rpc.Code(err) == proto.ErrOutOfRange {
				return // diverged: truncate again
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		p.mu.Lock()
		if p.epoch != epoch || p.log.LEO() != from {
			p.mu.Unlock()
			continue
		}
		err = p.log.AppendRecords(resp.Records)
		if hw := min(resp.HW, p.log.LEO()); hw > p.hw {
			p.hw = hw
		}
		// Our next fetch tells the leader we hold everything below its
		// offset, so the records must be durable before we fetch again.
		if err == nil && len(resp.Records) > 0 {
			err = p.persistLocked(p.log.LEO())
		}
		if err != nil {
			p.b.logf("%s: follower append: %v", p.tp, err)
		}
		p.mu.Unlock()
	}
}

// ---------------------------------------------------------------- helpers

// waitLocked waits on p.cond (p.mu held) until done() holds, the timeout
// passes or ctx ends.
func (p *partition) waitLocked(ctx context.Context, timeout time.Duration, done func() bool) {
	if done() || timeout <= 0 {
		return
	}
	expired := false
	t := time.AfterFunc(timeout, func() {
		p.mu.Lock()
		expired = true
		p.cond.Broadcast()
		p.mu.Unlock()
	})
	defer t.Stop()
	stop := context.AfterFunc(ctx, func() {
		p.mu.Lock()
		p.cond.Broadcast()
		p.mu.Unlock()
	})
	defer stop()
	for !done() && !expired && ctx.Err() == nil {
		p.cond.Wait()
	}
}

func (p *partition) status(digest bool, from, at int64) proto.ReplicaStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := proto.ReplicaStatus{TP: p.tp, Role: p.role, Epoch: p.epoch, LEO: p.log.LEO(), HW: p.hw, ISR: slices.Clone(p.isr),
		LogStart: p.log.LogStart(), Segments: p.log.Segments(), Bytes: p.log.Size()}
	if digest {
		if at == 0 {
			at = p.hw
		}
		st.DigestAt = min(at, p.log.LEO())
		st.Digest, _ = p.log.Digest(from, st.DigestAt)
	}
	return st
}

// ---------------------------------------------------------------- maintenance

// maintain applies retention (only below the HW, so only committed data is
// deleted) and checkpoints the HW.
func (p *partition) maintain() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n, err := p.log.EnforceRetention(time.Now(), p.hw); err != nil {
		p.b.logf("%s: retention: %v", p.tp, err)
	} else if n > 0 {
		p.b.counters.Add("segments_deleted", int64(n))
		p.b.logf("%s: retention deleted %d segment(s); log now starts at %d", p.tp, n, p.log.LogStart())
	}
	if p.hw != p.hwSaved {
		if err := os.WriteFile(filepath.Join(p.dir, "hw.checkpoint"), []byte(strconv.FormatInt(p.hw, 10)), 0o644); err == nil {
			p.hwSaved = p.hw
		}
	}
}

// loadHWCheckpoint restores the high watermark after a restart. Committed
// records are never un-committed, and truncation only ever removes
// uncommitted ones, so the saved value is a safe lower bound.
func (p *partition) loadHWCheckpoint() {
	data, err := os.ReadFile(filepath.Join(p.dir, "hw.checkpoint"))
	if err != nil {
		return
	}
	if hw, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64); err == nil {
		p.hw = max(p.log.LogStart(), min(hw, p.log.LEO()))
		p.hwSaved = p.hw
	}
}
