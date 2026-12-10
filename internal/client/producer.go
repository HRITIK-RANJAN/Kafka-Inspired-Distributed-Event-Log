package client

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// Result is the outcome of one produced record.
type Result struct {
	TP     proto.TP
	Offset int64
	Err    error
}

// Producer routes records by key and sends them in per-partition batches.
//
// A batch whose acknowledgement is lost (leader crash, timeout) is resent.
// With Idempotent set (the default) every partition has a random producer id
// and a sequence number per record, which the leader checks, so the resend is
// acknowledged at the original offsets and never stored twice, even across a
// leader failover: delivery is effectively exactly-once into the log. With
// Idempotent off a resend can be stored twice (at-least-once).
//
// Order within a partition is preserved because each partition has at most
// one batch in flight and a failed batch is retried before the next is sent.
//
// A leader that has too many uncommitted records answers Backpressure with a
// retry hint; the producer waits that long and resends, and its own bounded
// per-partition queue makes Send block when a partition cannot keep up.
type Producer struct {
	meta       *Meta
	Acks       int           // -1 = all in-sync replicas (default), 1 = leader only
	Linger     time.Duration // wait this long to fill a batch; default 2ms
	MaxBatch   int           // default 500
	Deadline   time.Duration // give up on a record after this; default 30s
	Idempotent bool          // producer ids and sequence numbers; default true

	retries      atomic.Int64
	backpressure atomic.Int64
	suppressed   atomic.Int64

	mu     sync.Mutex
	md     *proto.Metadata
	mdAt   time.Time
	queues map[proto.TP]chan pending
	wg     sync.WaitGroup
	closed bool
}

type pending struct {
	kv   proto.KV
	done chan Result
}

func NewProducer(meta *Meta) *Producer {
	return &Producer{meta: meta, Acks: -1, Linger: 2 * time.Millisecond, MaxBatch: 500, Deadline: 30 * time.Second,
		Idempotent: true, queues: map[proto.TP]chan pending{}}
}

// Retries counts resent batches.
func (p *Producer) Retries() int64 { return p.retries.Load() }

// BackpressureEvents counts Backpressure answers received from leaders.
func (p *Producer) BackpressureEvents() int64 { return p.backpressure.Load() }

// DuplicatesSuppressed counts resent batches the leader recognised and did not store again.
func (p *Producer) DuplicatesSuppressed() int64 { return p.suppressed.Load() }

func newPID() int64 { return rand.Int64N(1<<62) + 1 }

// PartitionFor maps a key to a partition (FNV-1a hash modulo partition count).
func PartitionFor(key string, partitions int) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(partitions))
}

// Send queues a record and returns a channel that receives its result.
func (p *Producer) Send(topic, key, value string) <-chan Result {
	done := make(chan Result, 1)
	md, err := p.metadata(false)
	if err != nil {
		done <- Result{Err: err}
		return done
	}
	n := md.Topics[topic]
	if n == 0 {
		done <- Result{Err: &rpc.Error{Code: proto.ErrUnknown, Msg: topic}}
		return done
	}
	tp := proto.TP{Topic: topic, Partition: PartitionFor(key, n)}
	p.queue(tp) <- pending{kv: proto.KV{Key: key, Value: value, Ts: time.Now().UnixNano()}, done: done}
	return done
}

// SendSync sends one record and waits for its result.
func (p *Producer) SendSync(topic, key, value string) Result { return <-p.Send(topic, key, value) }

// Close waits for queued records to finish.
func (p *Producer) Close() {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		for _, q := range p.queues {
			close(q)
		}
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *Producer) queue(tp proto.TP) chan pending {
	p.mu.Lock()
	defer p.mu.Unlock()
	q := p.queues[tp]
	if q == nil {
		q = make(chan pending, 4*p.MaxBatch)
		p.queues[tp] = q
		p.wg.Add(1)
		go p.worker(tp, q)
	}
	return q
}

func (p *Producer) worker(tp proto.TP, q chan pending) {
	defer p.wg.Done()
	var pid, seq int64 // idempotence state of this partition (pid 0 = off)
	for first := range q {
		if p.Idempotent && pid == 0 {
			pid, seq = newPID(), 0
		}
		batch := []pending{first}
		timer := time.NewTimer(p.Linger)
	fill:
		for len(batch) < p.MaxBatch {
			select {
			case x, ok := <-q:
				if !ok {
					break fill
				}
				batch = append(batch, x)
			case <-timer.C:
				break fill
			}
		}
		timer.Stop()
		base, err := p.sendBatch(tp, batch, pid, seq)
		if err != nil {
			pid = 0 // the batch may or may not be stored: continue under a fresh producer id
		} else {
			seq += int64(len(batch))
		}
		for i, x := range batch {
			x.done <- Result{TP: tp, Offset: base + int64(i), Err: err}
		}
	}
}

// sendBatch delivers one batch to the partition leader, retrying through
// leader changes until the deadline.
func (p *Producer) sendBatch(tp proto.TP, batch []pending, pid, baseSeq int64) (int64, error) {
	kvs := make([]proto.KV, len(batch))
	for i, x := range batch {
		kvs[i] = x.kv
	}
	req := proto.ProduceReq{TP: tp, Records: kvs, Acks: p.Acks, TimeoutMs: 5000, ProducerID: pid, BaseSeq: baseSeq}
	deadline := time.Now().Add(p.Deadline)
	backoff := 20 * time.Millisecond
	refresh := false
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			p.retries.Add(1)
		}
		md, err := p.metadata(refresh)
		var lastErr error
		if err == nil {
			addr := ""
			if pm := md.Partition(tp); pm != nil && pm.Leader > 0 {
				addr = md.BrokerAddr(pm.Leader)
			}
			if addr == "" {
				lastErr = fmt.Errorf("%s has no leader", tp)
			} else {
				var resp proto.ProduceResp
				if lastErr = rpc.CallT(addr, "/produce", 6*time.Second, &req, &resp); lastErr == nil {
					if resp.Duplicate {
						p.suppressed.Add(1)
					}
					return resp.BaseOffset, nil
				}
			}
		} else {
			lastErr = err
		}
		if !retriable(lastErr) || time.Now().After(deadline) {
			return 0, lastErr
		}
		var re *rpc.Error
		if errors.As(lastErr, &re) && re.Code == proto.ErrBackpressure {
			// The leader is healthy but full: wait as long as it asks, and keep
			// the cached metadata.
			p.backpressure.Add(1)
			time.Sleep(time.Duration(max(re.RetryMs, 10)) * time.Millisecond)
			continue
		}
		refresh = true
		time.Sleep(backoff)
		backoff = min(2*backoff, 200*time.Millisecond)
	}
}

func retriable(err error) bool {
	var e *rpc.Error
	if !errors.As(err, &e) {
		return true // network errors, missing leader
	}
	switch e.Code {
	case proto.ErrNotLeader, proto.ErrStaleEpoch, proto.ErrLeaseExpired, proto.ErrNotEnoughReplicas,
		proto.ErrTimeout, proto.ErrNoLeader, proto.ErrBackpressure:
		return true
	}
	return false
}

// metadata returns cached metadata, refreshing it when asked (at most every
// 50ms, so a burst of failing batches does not hammer the ownership service).
func (p *Producer) metadata(refresh bool) (*proto.Metadata, error) {
	p.mu.Lock()
	md, age := p.md, time.Since(p.mdAt)
	p.mu.Unlock()
	if md != nil && (!refresh || age < 50*time.Millisecond) {
		return md, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var fresh proto.Metadata
	if err := p.meta.Call(ctx, "/meta/metadata", &proto.Empty{}, &fresh); err != nil {
		if md != nil {
			return md, nil
		}
		return nil, err
	}
	p.mu.Lock()
	p.md, p.mdAt = &fresh, time.Now()
	p.mu.Unlock()
	return &fresh, nil
}
