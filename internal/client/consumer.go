package client

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// Consumer is one member of a consumer group.
//
// Delivery is at-least-once: offsets are committed only after Handle has
// processed the records (and Flush has made that durable), so a crash or a
// rebalance can re-deliver records processed since the last commit, but can
// never skip one. Records of one partition are handled in offset order.
type Consumer struct {
	meta  *Meta
	Group string
	Topic string
	ID    string

	// Handle processes one record. Calls for one partition are sequential;
	// different partitions are handled concurrently.
	Handle func(partition int, r proto.Record)
	// Flush, if set, runs before every commit (e.g. flush an output file).
	Flush func() error

	CommitInterval    time.Duration // default 200ms
	HeartbeatInterval time.Duration // default 200ms
	// MaxUnacked bounds, per partition, the records delivered to Handle but
	// not yet committed (0 = unlimited). A fetcher at the limit stops fetching
	// until a commit frees room, so a slow or stuck commit path cannot make
	// the unprocessed-and-uncommitted window (and so the re-delivery after a
	// crash) grow without limit.
	MaxUnacked int
	// Assignor chooses how the group splits partitions: range (default),
	// roundrobin or sticky. It applies only when this member creates the group.
	Assignor string
	// OnAssign, if set, is called after every (re)assignment.
	OnAssign func(generation uint64, partitions []int)

	mu        sync.Mutex
	gen       uint64
	positions map[int]int64 // next offset to process, for owned partitions
	committed map[int]int64 // last offset known to be committed, for owned partitions
	md        *proto.Metadata
	maxUnack  int64 // largest delivered-but-uncommitted count observed on any partition
}

// MaxObservedUnacked is the largest number of delivered-but-uncommitted
// records seen on one partition (for checking MaxUnacked).
func (c *Consumer) MaxObservedUnacked() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxUnack
}

func NewConsumer(meta *Meta, group, topic, id string) *Consumer {
	return &Consumer{meta: meta, Group: group, Topic: topic, ID: id,
		CommitInterval: 200 * time.Millisecond, HeartbeatInterval: 200 * time.Millisecond,
		positions: map[int]int64{}, committed: map[int]int64{}}
}

// Run consumes until ctx ends, then commits and leaves the group.
func (c *Consumer) Run(ctx context.Context) error {
	var ms proto.MemberState
	if err := c.meta.Call(ctx, "/group/join", &proto.JoinReq{Group: c.Group, Topic: c.Topic, Member: c.ID, Assignor: c.Assignor}, &ms); err != nil {
		return err
	}
	stopFetchers := c.assign(ctx, &ms)
	hb := time.NewTicker(c.HeartbeatInterval)
	cm := time.NewTicker(c.CommitInterval)
	defer hb.Stop()
	defer cm.Stop()
	for {
		select {
		case <-ctx.Done():
			stopFetchers()
			c.commit()
			_ = c.meta.CallT("/group/leave", 2*time.Second, &proto.LeaveReq{Group: c.Group, Member: c.ID}, &proto.Empty{})
			return nil
		case <-cm.C:
			c.commit()
		case <-hb.C:
			var next proto.MemberState
			err := c.meta.CallT("/group/heartbeat", time.Second, &proto.GroupHeartbeatReq{Group: c.Group, Member: c.ID}, &next)
			if rpc.Code(err) == "UnknownMember" { // removed (e.g. paused past the session timeout): rejoin
				err = c.meta.CallT("/group/join", 3*time.Second, &proto.JoinReq{Group: c.Group, Topic: c.Topic, Member: c.ID, Assignor: c.Assignor}, &next)
			}
			if err != nil || next.Generation == c.generation() {
				continue
			}
			stopFetchers()
			stopFetchers = c.assign(ctx, &next)
		}
	}
}

func (c *Consumer) generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// assign starts one fetcher per assigned partition. A partition we keep
// continues from our own position (or the committed offset if someone else
// got further); a new one starts at the committed offset.
func (c *Consumer) assign(ctx context.Context, ms *proto.MemberState) (stop func()) {
	c.mu.Lock()
	old := c.positions
	c.gen = ms.Generation
	c.positions, c.committed = map[int]int64{}, map[int]int64{}
	for _, p := range ms.Partitions {
		pos := ms.Offsets[p]
		c.committed[p] = pos
		if mine, ok := old[p]; ok && mine > pos {
			pos = mine
		}
		c.positions[p] = pos
	}
	start := maps.Clone(c.positions)
	c.mu.Unlock()
	if c.OnAssign != nil {
		c.OnAssign(ms.Generation, slices.Clone(ms.Partitions))
	}
	fctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for p, off := range start {
		wg.Add(1)
		go func() { defer wg.Done(); c.fetchLoop(fctx, p, off) }()
	}
	return func() { cancel(); wg.Wait() }
}

func (c *Consumer) fetchLoop(ctx context.Context, partition int, offset int64) {
	tp := proto.TP{Topic: c.Topic, Partition: partition}
	refresh := false
	for ctx.Err() == nil {
		addr := c.leaderAddr(tp, refresh)
		if addr == "" {
			refresh = true
			sleepCtx(ctx, 50*time.Millisecond)
			continue
		}
		room := c.waitForRoom(ctx, partition, offset)
		if ctx.Err() != nil {
			return
		}
		var resp proto.FetchResp
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := rpc.Call(rctx, addr, "/fetch", &proto.FetchReq{TP: tp, Offset: offset, MaxRecords: room, WaitMs: 500}, &resp)
		cancel()
		if err != nil {
			refresh = true
			sleepCtx(ctx, 30*time.Millisecond)
			continue
		}
		refresh = false
		for _, r := range resp.Records {
			if ctx.Err() != nil {
				return // revoked mid-batch: the rest is re-fetched by the next owner
			}
			c.Handle(partition, r)
			offset = r.Offset + 1
			c.mu.Lock()
			if _, ok := c.positions[partition]; ok {
				c.positions[partition] = offset
				c.maxUnack = max(c.maxUnack, offset-c.committed[partition])
			}
			c.mu.Unlock()
		}
	}
}

// commit makes processed records durable (Flush) and then commits their
// offsets with the current generation. A commit from a stale generation is
// rejected by the ownership service; those records will be re-delivered.
func (c *Consumer) commit() {
	if c.Flush != nil {
		if err := c.Flush(); err != nil {
			return
		}
	}
	c.mu.Lock()
	req := proto.CommitReq{Group: c.Group, Member: c.ID, Generation: c.gen, Offsets: maps.Clone(c.positions)}
	c.mu.Unlock()
	if len(req.Offsets) > 0 {
		if err := c.meta.CallT("/group/commit", 2*time.Second, &req, &proto.Empty{}); err == nil {
			c.mu.Lock()
			if c.gen == req.Generation {
				for p, o := range req.Offsets {
					c.committed[p] = max(c.committed[p], o)
				}
			}
			c.mu.Unlock()
		}
	}
}

// waitForRoom blocks while partition already has MaxUnacked delivered but
// uncommitted records, and returns how many more may be fetched.
func (c *Consumer) waitForRoom(ctx context.Context, partition int, offset int64) int {
	const batch = 1000
	if c.MaxUnacked <= 0 {
		return batch
	}
	for ctx.Err() == nil {
		c.mu.Lock()
		unacked := offset - c.committed[partition]
		c.mu.Unlock()
		if room := int64(c.MaxUnacked) - unacked; room > 0 {
			return int(min(room, batch))
		}
		sleepCtx(ctx, 5*time.Millisecond)
	}
	return batch
}

func (c *Consumer) leaderAddr(tp proto.TP, refresh bool) string {
	c.mu.Lock()
	md := c.md
	c.mu.Unlock()
	if md == nil || refresh {
		fresh, err := c.meta.Metadata(2 * time.Second)
		if err != nil {
			return ""
		}
		md = fresh
		c.mu.Lock()
		c.md = md
		c.mu.Unlock()
	}
	if pm := md.Partition(tp); pm != nil && pm.Leader > 0 {
		return md.BrokerAddr(pm.Leader)
	}
	return ""
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
