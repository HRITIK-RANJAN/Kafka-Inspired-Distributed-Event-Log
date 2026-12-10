package testcluster_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"kafkalog/internal/broker"
	"kafkalog/internal/client"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
	"kafkalog/internal/testcluster"
	"kafkalog/internal/verify"
)

// sender sends keyed records ("<name>:<key>:<seq>") until ctx ends and
// remembers every acknowledgement.
type sender struct {
	p    *client.Producer
	mu   sync.Mutex
	acks []verify.Ack
	errs atomic.Int64
	wg   sync.WaitGroup
}

func startSender(ctx context.Context, c *testcluster.Cluster, topic, name string, perSec int, idempotent bool) *sender {
	s := &sender{p: client.NewProducer(c.Meta)}
	s.p.Idempotent = idempotent
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		var inflight sync.WaitGroup
		sem := make(chan struct{}, 500)
		seq := map[string]int{}
		start := time.Now()
		for i := 0; ctx.Err() == nil; i++ {
			if ahead := time.Duration(i)*time.Second/time.Duration(perSec) - time.Since(start); ahead > 0 {
				time.Sleep(ahead)
			}
			key := fmt.Sprintf("k%d", i%20)
			seq[key]++
			value := fmt.Sprintf("%s:%s:%d", name, key, seq[key])
			sem <- struct{}{}
			ch := s.p.Send(topic, key, value)
			inflight.Add(1)
			go func() {
				defer inflight.Done()
				r := <-ch
				<-sem
				if r.Err != nil {
					s.errs.Add(1)
					return
				}
				s.mu.Lock()
				s.acks = append(s.acks, verify.Ack{Partition: r.TP.Partition, Offset: r.Offset, Key: key, Value: value})
				s.mu.Unlock()
			}()
		}
		inflight.Wait()
		s.p.Close()
	}()
	return s
}

func (s *sender) stop(cancel context.CancelFunc) []verify.Ack {
	cancel()
	s.wg.Wait()
	return s.acks
}

func TestProduceConsumeEndToEnd(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.CreateTopic("orders", 4, 3)
	p := client.NewProducer(c.Meta)
	const n = 4000
	var results []<-chan client.Result
	var acks []verify.Ack
	for i := range n {
		key := fmt.Sprintf("k%d", i%50)
		results = append(results, p.Send("orders", key, fmt.Sprintf("e2e:%s:%d", key, i/50+1)))
	}
	for i, r := range results {
		res := <-r
		if res.Err != nil {
			t.Fatal(res.Err)
		}
		key := fmt.Sprintf("k%d", i%50)
		acks = append(acks, verify.Ack{Partition: res.TP.Partition, Offset: res.Offset, Key: key, Value: fmt.Sprintf("e2e:%s:%d", key, i/50+1)})
	}
	p.Close()

	logs, err := c.Meta.ReadAll("orders")
	if err != nil {
		t.Fatal(err)
	}
	if rep := verify.Log(logs, acks); rep.Records != n || rep.LostAcked != 0 || rep.WrongOffset != 0 || rep.Duplicates != 0 || rep.OrderViolations != 0 {
		t.Fatalf("%+v", rep)
	}

	var mu sync.Mutex
	seen := map[int][]int64{}
	cons := client.NewConsumer(c.Meta, "g", "orders", "solo")
	cons.Handle = func(part int, r proto.Record) { mu.Lock(); seen[part] = append(seen[part], r.Offset); mu.Unlock() }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = cons.Run(ctx); close(done) }()
	total := func() (n int) {
		mu.Lock()
		defer mu.Unlock()
		for _, o := range seen {
			n += len(o)
		}
		return
	}
	if !c.Eventually(10*time.Second, func() bool { return total() == n }) {
		t.Fatalf("consumed %d of %d", total(), n)
	}
	cancel()
	<-done
	for part, offs := range seen {
		for i, o := range offs {
			if o != int64(i) {
				t.Fatalf("partition %d: record %d has offset %d", part, i, o)
			}
		}
	}
	g, err := c.Meta.Describe("g")
	if err != nil {
		t.Fatal(err)
	}
	sum := int64(0)
	for _, o := range g.Offsets {
		sum += o
	}
	if sum != n {
		t.Fatalf("committed %d of %d (%v)", sum, n, g.Offsets)
	}
	lag, err := c.Meta.Lag("g")
	if err != nil || len(lag) != 4 {
		t.Fatalf("lag: %v %v", err, lag)
	}
	for _, l := range lag {
		if l.Lag != 0 {
			t.Fatalf("lag after consuming everything: %+v", l)
		}
	}
}

// A leader is killed while idempotent producers run: nothing acknowledged is
// lost, nothing is stored twice and per-key order holds.
func TestPartitionLeaderKillLosesNothingAndDuplicatesNothing(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.CreateTopic("events", 6, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var senders []*sender
	for i := range 3 {
		senders = append(senders, startSender(ctx, c, "events", fmt.Sprintf("s%d", i), 3000, true))
	}
	time.Sleep(800 * time.Millisecond)
	victim := c.LeaderOf("events", 0)
	c.KillBroker(victim)
	if !c.Eventually(8*time.Second, func() bool {
		md, err := c.Meta.Metadata(time.Second)
		if err != nil {
			return false
		}
		for _, p := range md.Partitions {
			if p.TP.Topic == "events" && (p.Leader == victim || p.Leader < 0) {
				return false
			}
		}
		return true
	}) {
		t.Fatal("leaders of the dead broker were not replaced")
	}
	time.Sleep(800 * time.Millisecond)
	var acks []verify.Ack
	var errs int64
	for _, s := range senders {
		acks = append(acks, s.stop(cancel)...)
		errs += s.errs.Load()
	}
	if len(acks) < 1000 || errs != 0 {
		t.Fatalf("%d acks, %d errors", len(acks), errs)
	}
	logs, err := c.Meta.ReadAll("events")
	if err != nil {
		t.Fatal(err)
	}
	rep := verify.Log(logs, acks)
	if rep.LostAcked != 0 || rep.WrongOffset != 0 || rep.OrderViolations != 0 || rep.Duplicates != 0 {
		t.Fatalf("after killing broker %d: %+v", victim, rep)
	}
	t.Logf("killed broker %d; %d acks, %d retries total; %+v", victim, len(acks), senders[0].p.Retries()+senders[1].p.Retries()+senders[2].p.Retries(), rep)
}

// The Raft leader of the ownership service is killed: producers do not notice
// and the data path keeps running.
func TestOwnershipServiceLeaderKillIsInvisibleToProducers(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.CreateTopic("t", 3, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := startSender(ctx, c, "t", "m", 2000, true)
	time.Sleep(500 * time.Millisecond)
	leader := c.MetaLeader()
	if leader == 0 {
		t.Fatal("no ownership-service leader")
	}
	before, _ := c.Meta.Metadata(time.Second)
	c.KillMeta(leader)
	if !c.Eventually(5*time.Second, func() bool { l := c.MetaLeader(); return l != 0 && l != leader }) {
		t.Fatal("no new leader")
	}
	time.Sleep(time.Second)
	if err := c.Meta.CreateTopic("after", 2, 3); err != nil {
		t.Fatalf("metadata write after failover: %v", err)
	}
	acks := s.stop(cancel)
	after, _ := c.Meta.Metadata(time.Second)
	if s.errs.Load() != 0 || len(acks) < 500 {
		t.Fatalf("%d acks, %d errors", len(acks), s.errs.Load())
	}
	for _, p := range before.Partitions {
		if q := after.Partition(p.TP); q.Leader != p.Leader || q.Epoch != p.Epoch {
			t.Fatalf("%s changed leader/epoch during a metadata failover: %+v → %+v", p.TP, p, q)
		}
	}
}

// A retried batch is stored once; a sequence gap is refused; other producers
// and non-idempotent writes are unaffected.
func TestIdempotentProduceDeduplicatesRetries(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.CreateTopic("idem", 1, 3)
	tp := proto.TP{Topic: "idem", Partition: 0}
	md, _ := c.Meta.Metadata(time.Second)
	addr := md.BrokerAddr(md.Partition(tp).Leader)
	send := func(pid, seq int64, vals ...string) (*proto.ProduceResp, error) {
		var kvs []proto.KV
		for _, v := range vals {
			kvs = append(kvs, proto.KV{Key: "k", Value: v})
		}
		var resp proto.ProduceResp
		err := rpc.CallT(addr, "/produce", 5*time.Second, &proto.ProduceReq{TP: tp, Records: kvs, Acks: -1, TimeoutMs: 3000, ProducerID: pid, BaseSeq: seq}, &resp)
		return &resp, err
	}
	first, err := send(7, 0, "a", "b", "c")
	if err != nil || first.Duplicate || first.BaseOffset != 0 {
		t.Fatalf("%+v %v", first, err)
	}
	retry, err := send(7, 0, "a", "b", "c") // the acknowledgement was lost: the producer resends
	if err != nil || !retry.Duplicate || retry.BaseOffset != 0 {
		t.Fatalf("retry: %+v %v", retry, err)
	}
	next, err := send(7, 3, "d")
	if err != nil || next.Duplicate || next.BaseOffset != 3 {
		t.Fatalf("next: %+v %v", next, err)
	}
	if _, err := send(7, 9, "gap"); rpc.Code(err) != proto.ErrOutOfOrderSeq {
		t.Fatalf("sequence gap accepted: %v", err)
	}
	other, err := send(8, 0, "x") // another producer starts at its own sequence 0
	if err != nil || other.Duplicate || other.BaseOffset != 4 {
		t.Fatalf("other producer: %+v %v", other, err)
	}
	plain, err := send(0, 0, "n1", "n2") // non-idempotent
	if err != nil || plain.Duplicate || plain.BaseOffset != 5 {
		t.Fatalf("non-idempotent: %+v %v", plain, err)
	}
	logs, _ := c.Meta.ReadAll("idem")
	var got []string
	for _, r := range logs[0] {
		got = append(got, r.Value)
	}
	if !slices.Equal(got, []string{"a", "b", "c", "d", "x", "n1", "n2"}) {
		t.Fatalf("log %v", got)
	}

	// The producer table lives in the replicated log: after the leader dies the
	// new leader still recognises the retry, at the original offsets.
	leader := md.Partition(tp).Leader
	c.KillBroker(leader)
	if !c.Eventually(8*time.Second, func() bool { return c.LeaderOf("idem", 0) > 0 && c.LeaderOf("idem", 0) != leader }) {
		t.Fatal("no new leader")
	}
	md, _ = c.Meta.Metadata(time.Second)
	addr = md.BrokerAddr(md.Partition(tp).Leader)
	var retry2 *proto.ProduceResp
	if !c.Eventually(8*time.Second, func() bool { retry2, err = send(7, 3, "d"); return err == nil }) {
		t.Fatal(err)
	}
	if !retry2.Duplicate || retry2.BaseOffset != 3 {
		t.Fatalf("retry on the new leader: %+v", retry2)
	}
}

// A follower stops: the HW stalls until the ISR shrinks. The leader bounds its
// uncommitted tail and answers Backpressure instead of buffering without limit.
func TestBackpressureBoundsUncommittedTail(t *testing.T) {
	const limit = 200
	c := testcluster.New(t, testcluster.Options{Broker: broker.Config{MaxUncommitted: limit, LagMax: 30 * time.Second}})
	c.CreateTopic("bp", 1, 3)
	tp := proto.TP{Topic: "bp", Partition: 0}
	md, _ := c.Meta.Metadata(time.Second)
	pm := md.Partition(tp)
	leader := pm.Leader
	for _, r := range pm.Replicas {
		if r != leader {
			c.KillBroker(r) // both followers: the HW cannot move
		}
	}
	addr := md.BrokerAddr(leader)
	batch := make([]proto.KV, 50)
	for i := range batch {
		batch[i] = proto.KV{Key: "k", Value: "v"}
	}
	var bp *rpc.Error
	for i := 0; i < 20 && bp == nil; i++ {
		var resp proto.ProduceResp
		err := rpc.CallT(addr, "/produce", 5*time.Second, &proto.ProduceReq{TP: tp, Records: batch, Acks: 1}, &resp)
		if e, ok := err.(*rpc.Error); ok && e.Code == proto.ErrBackpressure {
			bp = e
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if bp == nil || bp.RetryMs <= 0 {
		t.Fatalf("no Backpressure answer: %+v", bp)
	}
	st, err := c.BrokerStatus(leader)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range st.Replicas {
		if r.TP == tp && r.LEO-r.HW > limit+int64(len(batch)) {
			t.Fatalf("uncommitted tail %d exceeds limit %d + one batch", r.LEO-r.HW, limit)
		}
	}
	for _, r := range pm.Replicas {
		if r != leader {
			c.StartBroker(r)
		}
	}
	// Followers are back: the HW catches up and produces are accepted again.
	if !c.Eventually(10*time.Second, func() bool {
		var resp proto.ProduceResp
		return rpc.CallT(addr, "/produce", 5*time.Second, &proto.ProduceReq{TP: tp, Records: batch[:1], Acks: 1}, &resp) == nil
	}) {
		t.Fatal("produces still refused after the followers returned")
	}
}

// Retention trims old segments on every replica, and a consumer that starts
// behind the log start is moved to the earliest retained record.
func TestRetentionTrimsReplicasAndConsumersSkipToLogStart(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{Broker: broker.Config{
		SegmentBytes: 4096, RetentionBytes: 20_000, Maintenance: 100 * time.Millisecond}})
	c.CreateTopic("ret", 1, 3)
	p := client.NewProducer(c.Meta)
	const n = 6000
	var last <-chan client.Result
	for i := range n {
		last = p.Send("ret", "k", fmt.Sprintf("record-%06d", i))
	}
	<-last
	p.Close()
	ok := c.Eventually(10*time.Second, func() bool {
		for id := range c.Addrs {
			st, err := c.BrokerStatus(id)
			if err != nil || len(st.Replicas) == 0 {
				return false
			}
			r := st.Replicas[0]
			if r.LogStart == 0 || r.Bytes > 20_000+4096 || r.HW != n {
				return false
			}
		}
		return true
	})
	if !ok {
		t.Fatal("retention did not trim every replica")
	}
	st, _ := c.BrokerStatus(1)
	start := st.Replicas[0].LogStart

	var mu sync.Mutex
	var first int64 = -1
	count := int64(0)
	cons := client.NewConsumer(c.Meta, "late", "ret", "c")
	cons.Handle = func(_ int, r proto.Record) {
		mu.Lock()
		if first < 0 {
			first = r.Offset
		}
		count++
		mu.Unlock()
	}
	ctx, cancel := context.WithCancel(context.Background())
	go cons.Run(ctx)
	defer cancel()
	if !c.Eventually(10*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return count == n-start }) {
		mu.Lock()
		t.Fatalf("consumer got %d records starting at %d; want %d starting at %d", count, first, n-start, start)
	}
	mu.Lock()
	defer mu.Unlock()
	if first != start {
		t.Fatalf("consumer started at %d, log starts at %d", first, start)
	}
}

// A follower that was down while the leader's retention deleted what it still
// needs resets to the leader's log start and converges.
func TestFollowerBehindRetentionResetsAndConverges(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{Broker: broker.Config{
		SegmentBytes: 4096, RetentionBytes: 16_000, Maintenance: 100 * time.Millisecond, LagMax: 400 * time.Millisecond}})
	c.CreateTopic("lag", 1, 3)
	tp := proto.TP{Topic: "lag", Partition: 0}
	md, _ := c.Meta.Metadata(time.Second)
	pm := md.Partition(tp)
	var follower int
	for _, r := range pm.Replicas {
		if r != pm.Leader {
			follower = r
		}
	}
	p := client.NewProducer(c.Meta)
	send := func(from, to int) {
		var last <-chan client.Result
		for i := from; i < to; i++ {
			last = p.Send("lag", "k", fmt.Sprintf("record-%06d", i))
		}
		if r := <-last; r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	send(0, 500)
	c.KillBroker(follower)
	c.WaitISR("lag", 2, 10*time.Second)
	send(500, 8000) // far more than retention keeps
	p.Close()
	leaderTrimmed := c.Eventually(10*time.Second, func() bool {
		st, err := c.BrokerStatus(pm.Leader)
		return err == nil && st.Replicas[0].LogStart > 500
	})
	if !leaderTrimmed {
		t.Fatal("leader did not trim")
	}
	c.StartBroker(follower)
	c.WaitISR("lag", 3, 15*time.Second)
	ls, _ := c.BrokerStatus(pm.Leader)
	if !c.Eventually(10*time.Second, func() bool {
		fs, err := c.BrokerStatus(follower)
		l, _ := c.BrokerStatus(pm.Leader)
		return err == nil && fs.Replicas[0].LEO == l.Replicas[0].LEO && fs.Replicas[0].LogStart >= ls.Replicas[0].LogStart-4096
	}) {
		fs, _ := c.BrokerStatus(follower)
		t.Fatalf("follower did not converge: %+v vs leader %+v", fs.Replicas, ls.Replicas)
	}
}

// Generations fence stale owners: after a second member joins, the first
// member's old-generation commit is refused and the offsets do not change.
func TestStaleGenerationCommitIsFenced(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.CreateTopic("fence", 4, 3)
	var a proto.MemberState
	if err := c.Meta.CallT("/group/join", 3*time.Second, &proto.JoinReq{Group: "g", Topic: "fence", Member: "a", Assignor: "sticky"}, &a); err != nil {
		t.Fatal(err)
	}
	if err := c.Meta.CallT("/group/commit", 3*time.Second, &proto.CommitReq{Group: "g", Member: "a", Generation: a.Generation, Offsets: map[int]int64{0: 10}}, &proto.Empty{}); err != nil {
		t.Fatal(err)
	}
	var b proto.MemberState
	if err := c.Meta.CallT("/group/join", 3*time.Second, &proto.JoinReq{Group: "g", Topic: "fence", Member: "b"}, &b); err != nil {
		t.Fatal(err)
	}
	err := c.Meta.CallT("/group/commit", 3*time.Second, &proto.CommitReq{Group: "g", Member: "a", Generation: a.Generation, Offsets: map[int]int64{0: 99}}, &proto.Empty{})
	if rpc.Code(err) != proto.ErrIllegalGeneration {
		t.Fatalf("stale commit accepted: %v", err)
	}
	g, _ := c.Meta.Describe("g")
	if g.Offsets[0] != 10 || g.Assignor != "sticky" {
		t.Fatalf("%+v", g)
	}
}

// With MaxUnacked set, a stalled commit path cannot let the delivered-but-
// uncommitted window grow past the cap.
func TestConsumerMaxUnackedBoundsTheUncommittedWindow(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	c.CreateTopic("mu", 1, 3)
	p := client.NewProducer(c.Meta)
	var last <-chan client.Result
	for i := range 3000 {
		last = p.Send("mu", "k", fmt.Sprintf("v%d", i))
	}
	<-last
	p.Close()
	var got atomic.Int64
	cons := client.NewConsumer(c.Meta, "slow", "mu", "c")
	cons.MaxUnacked = 100
	cons.CommitInterval = 150 * time.Millisecond
	cons.Handle = func(int, proto.Record) { got.Add(1) }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = cons.Run(ctx); close(done) }()
	if !c.Eventually(15*time.Second, func() bool { return got.Load() == 3000 }) {
		t.Fatalf("consumed %d", got.Load())
	}
	cancel()
	<-done
	if m := cons.MaxObservedUnacked(); m > 100 || m == 0 {
		t.Fatalf("max delivered-but-uncommitted = %d, cap 100", m)
	}
}
