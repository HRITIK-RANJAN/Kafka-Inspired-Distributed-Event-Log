// Package broker stores partition replicas and serves produce and fetch.
//
// Files:
//
//	broker.go     the process: heartbeats and lease, metadata, maintenance, HTTP API
//	partition.go  one replica: leader (produce, HW, ISR, idempotence, backpressure)
//	              and follower (truncate, fetch)
package broker

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/durable"
	"kafkalog/internal/logging"
	"kafkalog/internal/metrics"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
	"kafkalog/internal/storage"
)

// Config configures one broker.
type Config struct {
	ID        int
	Addr      string
	MetaAddrs []string
	DataDir   string
	Fsync     bool // fsync appends before they count as replicated (otherwise durability rests on replication, as in Kafka)
	// FsyncInline is the baseline: fsync while holding the partition lock, one
	// flush per partition. The default is group commit through a shared flusher.
	FsyncInline bool
	Heartbeat   time.Duration // default 100ms
	Lease       time.Duration // lead only within this long after a successful heartbeat; default 800ms
	LagMax      time.Duration // follower leaves the ISR after this long behind; default 500ms
	MinISR      int           // acks=all needs at least this many in-sync replicas; default 2

	// Log storage.
	SegmentBytes   int64         // roll a segment at this size; default 64 MiB
	RetentionBytes int64         // delete oldest segments beyond this log size (0 = keep all)
	RetentionTime  time.Duration // delete segments not written for this long (0 = keep all)
	Maintenance    time.Duration // how often retention and the HW checkpoint run; default 1s

	// MaxUncommitted bounds, per partition, the records appended but not yet
	// committed (LEO − HW). Beyond it produces get a Backpressure error with a
	// retry hint instead of growing the uncommitted tail without limit.
	MaxUncommitted int64 // default 500 000

	Logger *slog.Logger
}

// Broker is one broker process.
type Broker struct {
	cfg         Config
	logf        func(string, ...any)
	meta        *client.Meta
	incarnation int64
	counters    *metrics.Counters

	flusher    *durable.Flusher // shared by all partitions (group commit)
	mu         sync.Mutex
	md         *proto.Metadata
	parts      map[proto.TP]*partition
	leaseUntil time.Time
	done       bool
	stop       chan struct{}
}

func New(cfg Config) (*Broker, error) {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 100 * time.Millisecond
	}
	if cfg.Lease == 0 {
		cfg.Lease = 800 * time.Millisecond
	}
	if cfg.LagMax == 0 {
		cfg.LagMax = 500 * time.Millisecond
	}
	if cfg.MinISR == 0 {
		cfg.MinISR = 2
	}
	if cfg.Maintenance == 0 {
		cfg.Maintenance = time.Second
	}
	if cfg.MaxUncommitted == 0 {
		cfg.MaxUncommitted = 500_000
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	b := &Broker{
		cfg: cfg, logf: logging.Printf(cfg.Logger), meta: client.NewMeta(cfg.MetaAddrs), counters: metrics.NewCounters(),
		incarnation: time.Now().UnixNano(), md: &proto.Metadata{},
		parts: map[proto.TP]*partition{}, stop: make(chan struct{}),
	}
	b.meta.Timeout = cfg.Heartbeat * 3
	if cfg.Fsync && !cfg.FsyncInline {
		b.flusher = durable.New()
	}
	return b, nil
}

func (b *Broker) Start() {
	go b.heartbeatLoop()
	go b.maintenanceLoop()
}

// Counters exposes the broker's counters (also served at /metrics).
func (b *Broker) Counters() *metrics.Counters { return b.counters }

func (b *Broker) Stop() {
	b.mu.Lock()
	b.done = true
	b.mu.Unlock()
	close(b.stop)
}

func (b *Broker) stopped() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.done
}

// heartbeatLoop renews the lease and pulls metadata changes. The lease is
// measured from when the heartbeat was *sent*, so it always expires before
// the ownership service (which counts from when it *received* the last one,
// with a longer timeout) can elect a replacement leader.
func (b *Broker) heartbeatLoop() {
	t := time.NewTicker(b.cfg.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-t.C:
		}
		b.mu.Lock()
		req := proto.BrokerHeartbeatReq{ID: b.cfg.ID, Addr: b.cfg.Addr, Incarnation: b.incarnation, Version: b.md.Version}
		b.mu.Unlock()
		sent := time.Now()
		var resp proto.BrokerHeartbeatResp
		if err := b.meta.CallT("/broker/heartbeat", b.cfg.Heartbeat*3, &req, &resp); err != nil {
			continue
		}
		b.mu.Lock()
		b.leaseUntil = sent.Add(b.cfg.Lease)
		b.mu.Unlock()
		if resp.Metadata != nil {
			b.apply(resp.Metadata)
		}
	}
}

func (b *Broker) leaseValid() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return time.Now().Before(b.leaseUntil)
}

// apply hands each partition hosted here its committed ownership record.
func (b *Broker) apply(md *proto.Metadata) {
	b.mu.Lock()
	if md.Version <= b.md.Version {
		b.mu.Unlock()
		return
	}
	b.md = md
	b.mu.Unlock()
	for _, pm := range md.Partitions {
		if !slices.Contains(pm.Replicas, b.cfg.ID) {
			continue
		}
		p, err := b.partition(pm.TP, true)
		if err != nil {
			b.logf("%s: open: %v", pm.TP, err)
			continue
		}
		p.update(pm)
	}
}

func (b *Broker) partition(tp proto.TP, create bool) (*partition, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if p := b.parts[tp]; p != nil || !create {
		return p, nil
	}
	dir := filepath.Join(b.cfg.DataDir, tp.String())
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l, err := storage.Open(dir, storage.Options{
		SegmentBytes: b.cfg.SegmentBytes, RetentionBytes: b.cfg.RetentionBytes, RetentionTime: b.cfg.RetentionTime,
	})
	if err != nil {
		return nil, err
	}
	p := &partition{b: b, tp: tp, dir: dir, log: l, role: roleOffline, fetched: map[int]int64{}, caughtUp: map[int]time.Time{}}
	p.loadHWCheckpoint()
	p.cond = sync.NewCond(&p.mu)
	b.parts[tp] = p
	return p, nil
}

// maintenanceLoop applies retention and checkpoints high watermarks. Retention
// only ever deletes committed data (below the HW), on leaders and followers alike.
func (b *Broker) maintenanceLoop() {
	t := time.NewTicker(b.cfg.Maintenance)
	defer t.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-t.C:
		}
		b.mu.Lock()
		parts := make([]*partition, 0, len(b.parts))
		for _, p := range b.parts {
			parts = append(parts, p)
		}
		b.mu.Unlock()
		for _, p := range parts {
			p.maintain()
		}
	}
}

func (b *Broker) brokerAddr(id int) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.md.BrokerAddr(id)
}

// ---------------------------------------------------------------- HTTP API

func (b *Broker) Handler() http.Handler {
	mux := http.NewServeMux()
	rpc.Handle(mux, "/produce", func(ctx context.Context, r *proto.ProduceReq) (*proto.ProduceResp, error) {
		p, err := b.lookup(r.TP)
		if err != nil {
			return nil, err
		}
		return p.produce(ctx, r)
	})
	rpc.Handle(mux, "/fetch", func(ctx context.Context, r *proto.FetchReq) (*proto.FetchResp, error) {
		p, err := b.lookup(r.TP)
		if err != nil {
			return nil, err
		}
		return p.fetch(ctx, r)
	})
	rpc.Handle(mux, "/epoch-end", func(_ context.Context, r *proto.EpochEndReq) (*proto.EpochEndResp, error) {
		p, err := b.lookup(r.TP)
		if err != nil {
			return nil, err
		}
		return p.epochEnd(r)
	})
	rpc.Handle(mux, "/status", b.handleStatus)
	rpc.RegisterAdmin(mux)
	mux.Handle("/metrics", metrics.Handler(b.counters, b.gauges))
	return mux
}

// gauges reports the live state of every partition replica for /metrics.
func (b *Broker) gauges() map[string]any {
	st, _ := b.handleStatus(context.Background(), &proto.BrokerStatusReq{})
	parts := map[string]any{}
	for _, r := range st.Replicas {
		parts[r.TP.String()] = map[string]any{
			"role": r.Role, "epoch": r.Epoch, "leo": r.LEO, "hw": r.HW, "uncommitted": r.LEO - r.HW,
			"logStart": r.LogStart, "segments": r.Segments, "bytes": r.Bytes, "isr": r.ISR,
		}
	}
	return map[string]any{"brokerId": b.cfg.ID, "leaseValid": st.LeaseValid, "partitions": parts}
}

func (b *Broker) lookup(tp proto.TP) (*partition, error) {
	p, _ := b.partition(tp, false)
	if p == nil {
		return nil, &rpc.Error{Code: proto.ErrNotLeader, Msg: fmt.Sprintf("broker %d does not host %s", b.cfg.ID, tp)}
	}
	return p, nil
}

func (b *Broker) handleStatus(_ context.Context, r *proto.BrokerStatusReq) (*proto.BrokerStatus, error) {
	b.mu.Lock()
	parts := make([]*partition, 0, len(b.parts))
	for _, p := range b.parts {
		parts = append(parts, p)
	}
	b.mu.Unlock()
	st := &proto.BrokerStatus{ID: b.cfg.ID, LeaseValid: b.leaseValid()}
	for _, p := range parts {
		st.Replicas = append(st.Replicas, p.status(r.Digest, r.DigestFrom, r.DigestAt))
	}
	slices.SortFunc(st.Replicas, func(a, b proto.ReplicaStatus) int {
		if a.TP.Topic != b.TP.Topic {
			if a.TP.Topic < b.TP.Topic {
				return -1
			}
			return 1
		}
		return a.TP.Partition - b.TP.Partition
	})
	return st, nil
}
