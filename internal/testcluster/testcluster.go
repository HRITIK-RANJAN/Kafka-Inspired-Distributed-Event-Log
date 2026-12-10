// Package testcluster runs a real ownership service (3 Raft nodes) and
// brokers inside the test process, over real loopback HTTP, so integration
// tests can crash and restart nodes without spawning binaries. Killing a node
// closes its listener and stops its goroutines; the files stay, so a restart
// recovers from disk exactly like a restarted process.
package testcluster

import (
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"kafkalog/internal/broker"
	"kafkalog/internal/client"
	"kafkalog/internal/meta"
)

// Options tune the cluster. Zero values give fast failure detection.
type Options struct {
	Brokers        int
	Broker         broker.Config // ID, Addr, MetaAddrs and DataDir are filled in
	BrokerTimeout  time.Duration // default 600ms (> the broker lease)
	SessionTimeout time.Duration // default 800ms
}

type Cluster struct {
	t         testing.TB
	dir       string
	opt       Options
	MetaAddrs map[int]string
	Addrs     map[int]string // broker id -> address
	Meta      *client.Meta

	metas   map[int]*metaNode
	brokers map[int]*brokerNode
}

type metaNode struct {
	srv  *meta.Server
	http *http.Server
}

type brokerNode struct {
	b    *broker.Broker
	http *http.Server
}

// New starts 3 ownership-service nodes and opt.Brokers brokers (default 3)
// and waits until every broker is registered. Everything stops with the test.
func New(t testing.TB, opt Options) *Cluster {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test: skipped with -short")
	}
	if opt.Brokers == 0 {
		opt.Brokers = 3
	}
	if opt.Broker.Lease == 0 {
		opt.Broker.Lease = 400 * time.Millisecond
	}
	if opt.BrokerTimeout == 0 {
		opt.BrokerTimeout = 600 * time.Millisecond
	}
	if opt.SessionTimeout == 0 {
		opt.SessionTimeout = 800 * time.Millisecond
	}
	c := &Cluster{t: t, dir: t.TempDir(), opt: opt, MetaAddrs: map[int]string{}, Addrs: map[int]string{},
		metas: map[int]*metaNode{}, brokers: map[int]*brokerNode{}}
	for id := 1; id <= 3; id++ {
		c.MetaAddrs[id] = freeAddr(t)
	}
	for id := 1; id <= opt.Brokers; id++ {
		c.Addrs[id] = freeAddr(t)
	}
	c.Meta = client.NewMeta(c.metaList())
	t.Cleanup(c.Close)
	for id := range c.MetaAddrs {
		c.StartMeta(id)
	}
	for id := range c.Addrs {
		c.StartBroker(id)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if md, err := c.Meta.Metadata(time.Second); err == nil && len(md.Brokers) == opt.Brokers {
			return c
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("brokers did not register")
	return nil
}

func (c *Cluster) metaList() []string {
	var out []string
	for id := 1; id <= len(c.MetaAddrs); id++ {
		out = append(out, c.MetaAddrs[id])
	}
	return out
}

func freeAddr(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func serve(t testing.TB, addr string, h http.Handler) *http.Server {
	var l net.Listener
	var err error
	for i := 0; i < 50; i++ { // a just-closed port may take a moment to free up
		if l, err = net.Listen("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(l)
	return srv
}

// StartMeta starts (or restarts) ownership-service node id.
func (c *Cluster) StartMeta(id int) {
	c.t.Helper()
	peers := map[int]string{}
	for i, a := range c.MetaAddrs {
		peers[i] = a
	}
	s, err := meta.NewServer(meta.Config{ID: id, Peers: peers, DataDir: filepath.Join(c.dir, fmt.Sprintf("meta%d", id)),
		BrokerTimeout: c.opt.BrokerTimeout, SessionTimeout: c.opt.SessionTimeout})
	if err != nil {
		c.t.Fatal(err)
	}
	c.metas[id] = &metaNode{srv: s, http: serve(c.t, c.MetaAddrs[id], s.Handler())}
}

// KillMeta crashes ownership-service node id.
func (c *Cluster) KillMeta(id int) {
	if n := c.metas[id]; n != nil {
		n.http.Close()
		n.srv.Stop()
		delete(c.metas, id)
	}
}

// StartBroker starts (or restarts) broker id.
func (c *Cluster) StartBroker(id int) {
	c.t.Helper()
	cfg := c.opt.Broker
	cfg.ID, cfg.Addr, cfg.MetaAddrs = id, c.Addrs[id], c.metaList()
	cfg.DataDir = filepath.Join(c.dir, fmt.Sprintf("broker%d", id))
	b, err := broker.New(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	b.Start()
	c.brokers[id] = &brokerNode{b: b, http: serve(c.t, c.Addrs[id], b.Handler())}
}

// KillBroker crashes broker id.
func (c *Cluster) KillBroker(id int) {
	if n := c.brokers[id]; n != nil {
		n.http.Close()
		n.b.Stop()
		delete(c.brokers, id)
	}
}

// Broker returns the running broker id (nil if killed).
func (c *Cluster) Broker(id int) *broker.Broker {
	if n := c.brokers[id]; n != nil {
		return n.b
	}
	return nil
}

func (c *Cluster) Close() {
	for id := range c.brokers {
		c.KillBroker(id)
	}
	for id := range c.metas {
		c.KillMeta(id)
	}
}

// CreateTopic creates a topic and waits until every partition has a leader
// and a full ISR.
func (c *Cluster) CreateTopic(topic string, partitions, replication int) {
	c.t.Helper()
	if err := c.Meta.CreateTopic(topic, partitions, replication); err != nil {
		c.t.Fatal(err)
	}
	c.WaitISR(topic, replication, 10*time.Second)
	c.WaitLeading(topic, 10*time.Second)
}

// WaitLeading waits until every partition's leader broker has applied the
// metadata and acts as leader (brokers learn metadata on their next heartbeat).
func (c *Cluster) WaitLeading(topic string, timeout time.Duration) {
	c.t.Helper()
	if !c.Eventually(timeout, func() bool {
		md, err := c.Meta.Metadata(time.Second)
		if err != nil {
			return false
		}
		for _, p := range md.Partitions {
			if p.TP.Topic != topic {
				continue
			}
			st, err := c.BrokerStatus(p.Leader)
			if err != nil {
				return false
			}
			led := false
			for _, r := range st.Replicas {
				led = led || (r.TP == p.TP && r.Role == "leader" && r.Epoch == p.Epoch)
			}
			if !led {
				return false
			}
		}
		return true
	}) {
		c.t.Fatalf("%s: leaders did not take over within %v", topic, timeout)
	}
}

// WaitISR waits until every partition of topic has a leader and an ISR of size isr.
func (c *Cluster) WaitISR(topic string, isr int, timeout time.Duration) {
	c.t.Helper()
	if !c.Eventually(timeout, func() bool {
		md, err := c.Meta.Metadata(time.Second)
		if err != nil || md.Topics[topic] == 0 {
			return false
		}
		for _, p := range md.Partitions {
			if p.TP.Topic == topic && (p.Leader < 0 || len(p.ISR) != isr) {
				return false
			}
		}
		return true
	}) {
		c.t.Fatalf("%s: ISR of size %d not reached within %v", topic, isr, timeout)
	}
}

// Eventually polls cond until it holds or the timeout passes.
func (c *Cluster) Eventually(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return cond()
}

// LeaderOf returns the broker leading the partition.
func (c *Cluster) LeaderOf(topic string, partition int) int {
	md, err := c.Meta.Metadata(time.Second)
	if err != nil {
		return 0
	}
	for _, p := range md.Partitions {
		if p.TP.Topic == topic && p.TP.Partition == partition {
			return p.Leader
		}
	}
	return 0
}

// MetaLeader returns the id of the Raft leader of the ownership service (0 if none).
func (c *Cluster) MetaLeader() int {
	for id := range c.metas {
		var st struct{ Role string }
		if err := callStatus(c.MetaAddrs[id], &st); err == nil && st.Role == "leader" {
			return id
		}
	}
	return 0
}
