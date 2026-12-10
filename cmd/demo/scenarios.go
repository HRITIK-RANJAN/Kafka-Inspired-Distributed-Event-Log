package main

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/cluster"
	"kafkalog/internal/metrics"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// ---------------------------------------------------------------- basic

// scBasic: produce keyed records with acks=all, check per-key order and
// replication, then consume everything with a consumer group.
func scBasic(e *env) *Scenario {
	s := newScenario("basic", "Keyed produce, replication, commit watermark, consumer group")
	const topic, n = "orders", 50_000
	err := e.cl.Meta.CreateTopic(topic, 6, 3)
	s.check("topic created with 6 partitions × 3 replicas", err == nil && e.cl.WaitHealthy(topic, 3, 5*time.Second) == nil, "%s", errS(err))
	md, _ := e.cl.Meta.Metadata(time.Second)
	s.check("partition leaders spread over the brokers", len(leaderCounts(md, topic)) == 3, "%v", leaderCounts(md, topic))

	l := &load{}
	start := time.Now()
	l.run(context.Background(), e.cl.Meta, topic, "p1", 100, n/2, 4000)
	l.run(context.Background(), e.cl.Meta, topic, "p2", 100, n/2, 4000)
	l.wait()
	el := time.Since(start)
	acks, errs := l.snapshot()
	s.check("every record acknowledged (acks=all)", len(acks) == n && len(errs) == 0, "%d acks, %d errors", len(acks), len(errs))

	logs, err := readTopic(e.cl, topic)
	f := analyse(logs, acks)
	s.check("every acknowledged record is below the HW at its acknowledged offset", err == nil && f.missing == 0 && f.wrongOffset == 0,
		"missing=%d wrongOffset=%d", f.missing, f.wrongOffset)
	s.check("per-key order preserved within each partition", f.orderViolations == 0, "violations=%d", f.orderViolations)
	s.check("no duplicates without failures", f.duplicates == 0, "duplicates=%d", f.duplicates)
	_, cerr := e.cl.WaitConverged(topic, 5*time.Second)
	s.check("all 3 replicas of every partition identical", cerr == nil, "%s", errS(cerr))

	// Consume with a one-member group until the committed offsets reach the HW.
	var mu sync.Mutex
	seen := map[int][]int64{}
	c := client.NewConsumer(e.cl.Meta, "basic-group", topic, "solo")
	c.Handle = func(p int, r proto.Record) { mu.Lock(); seen[p] = append(seen[p], r.Offset); mu.Unlock() }
	ctx, cancel := context.WithCancel(context.Background())
	cstart := time.Now()
	done := make(chan struct{})
	go func() { _ = c.Run(ctx); close(done) }()
	total := func() int {
		mu.Lock()
		defer mu.Unlock()
		t := 0
		for _, o := range seen {
			t += len(o)
		}
		return t
	}
	for time.Since(cstart) < 20*time.Second && total() < n {
		time.Sleep(20 * time.Millisecond)
	}
	cel := time.Since(cstart)
	time.Sleep(400 * time.Millisecond) // one more commit
	cancel()
	<-done
	inOrder := true
	for _, offs := range seen {
		for i, o := range offs {
			if o != int64(i) {
				inOrder = false
			}
		}
	}
	s.check("consumer received every record once, in offset order per partition", total() == n && inOrder, "%d records", total())
	g, err := e.cl.Meta.Describe("basic-group")
	committed := int64(0)
	if err == nil {
		for _, o := range g.Offsets {
			committed += o
		}
	}
	s.check("committed offsets reached the end of every partition", committed == n, "sum of committed offsets = %d", committed)

	s.metric("produce (2 producers, acks=all, batches ≤500)", "%d records in %.2fs = %s; send → ack p50 %.1f ms, p99 %.1f ms",
		n, el.Seconds(), rate(n, el), l.lat.Summary().P50Ms, l.lat.Summary().P99Ms)
	s.metric("consume (1 member, 6 partitions)", "%s", rate(n, cel))
	s.note("Records are routed by FNV hash of the key, so one key always lands in one partition; each producer keeps one batch in flight per partition, so a key's records keep their order. Consumers only ever see records below the high watermark (on every in-sync replica).")
	return s
}

// ---------------------------------------------------------------- leader failure

// scLeaderFailure: SIGKILL the broker that leads the most partitions while
// three producers run, then restart it.
func scLeaderFailure(e *env) *Scenario {
	s := newScenario("leader-failure", "Partition leader SIGKILLed under load, then restarted")
	const topic = "events"
	_ = e.cl.Meta.CreateTopic(topic, 6, 3)
	_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)

	ctx, stop := context.WithCancel(context.Background())
	l := &load{}
	for i := range 3 {
		l.run(ctx, e.cl.Meta, topic, fmt.Sprintf("lf%d", i), 50, 0, 500)
	}
	time.Sleep(1500 * time.Millisecond)

	md, _ := e.cl.Meta.Metadata(time.Second)
	victim := busiestLeader(md, topic)
	before := map[int]proto.Partition{}
	for _, p := range md.Partitions {
		if p.TP.Topic == topic {
			before[p.TP.Partition] = p
		}
	}
	// Committed prefix of every partition the victim leads, just before the crash.
	type prefix struct {
		hw     int64
		digest string
	}
	committed := map[int]prefix{}
	if st, err := e.cl.BrokerStatus(victim, true, 0); err == nil {
		for _, r := range st.Replicas {
			if r.TP.Topic == topic && r.Role == "leader" {
				committed[r.TP.Partition] = prefix{r.DigestAt, r.Digest}
			}
		}
	}
	killAt := time.Now()
	e.cl.Kill(fmt.Sprintf("broker%d", victim))
	fmt.Printf("  killed broker %d (led %d partitions)\n", victim, leaderCounts(md, topic)[victim])

	// Wait for new leaders.
	var electedAt time.Time
	for time.Since(killAt) < 10*time.Second {
		md2, err := e.cl.Meta.Metadata(time.Second)
		if err == nil && !slices.Contains(slices.Collect(maps.Keys(leaderCounts(md2, topic))), victim) {
			electedAt = time.Now()
			md = md2
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	restartAt := time.Now()
	rerr := e.cl.StartBroker(victim)
	time.Sleep(1500 * time.Millisecond)
	stop()
	l.wait()
	hws, cerr := e.cl.WaitConverged(topic, 15*time.Second)
	rejoin := time.Since(restartAt)

	acks, errs := l.snapshot()
	logs, err := readTopic(e.cl, topic)
	f := analyse(logs, acks)
	newEpochOK := true
	moved := 0
	for p, old := range before {
		np := md.Partition(proto.TP{Topic: topic, Partition: p})
		if old.Leader == victim {
			moved++
			newEpochOK = newEpochOK && np.Leader != victim && np.Leader > 0 && np.Epoch > old.Epoch && old.InISR(np.Leader)
		}
	}
	s.check("ownership service elected a new in-sync leader with a higher epoch for every partition of the dead broker",
		!electedAt.IsZero() && newEpochOK, "%d partitions moved in %s", moved, fmtMs(electedAt.Sub(killAt)))
	s.check("no acknowledged record lost", err == nil && f.missing == 0 && f.wrongOffset == 0, "%d acks; missing=%d wrongOffset=%d", len(acks), f.missing, f.wrongOffset)
	survived := 0
	for p, pre := range committed {
		st, err := e.cl.BrokerStatus(md.Partition(proto.TP{Topic: topic, Partition: p}).Leader, true, pre.hw)
		if err != nil {
			continue
		}
		for _, r := range st.Replicas {
			if r.TP.Partition == p && r.TP.Topic == topic && r.DigestAt == pre.hw && r.Digest == pre.digest {
				survived++
			}
		}
	}
	s.check("records committed before the crash are byte-identical on the new leaders", survived == len(committed) && len(committed) > 0,
		"%d/%d partitions' pre-crash committed prefixes verified", survived, len(committed))
	s.check("per-key order preserved", f.orderViolations == 0, "violations=%d", f.orderViolations)
	s.check("no duplicates: batches resent after the crash were recognised by producer id and sequence", f.duplicates == 0, "%d duplicates, %d batches resent, %d resends recognised by the leader",
		f.duplicates, l.retries, l.suppressed)
	s.check("producers saw no errors (retries absorbed the failover)", len(errs) == 0, "%d errors", len(errs))
	s.check("restarted broker caught up; all replicas identical", rerr == nil && cerr == nil, "%s", errS(cerr))

	var worst time.Duration
	for p, old := range before {
		if old.Leader == victim {
			worst = max(worst, maxGapAfter(acks, topic, p, killAt.Add(-time.Second)))
		}
	}
	total := int64(0)
	for _, hw := range hws {
		total += hw
	}
	s.metric("failure detected and leaders re-elected", "%s after the kill (lease 800 ms, timeout 1200 ms)", fmtMs(electedAt.Sub(killAt)))
	s.metric("longest produce pause on an affected partition", "%s", fmtMs(worst))
	s.metric("longest pause where the dead broker was only a follower", "%s (HW waits until the ISR shrinks: lag.max 500 ms + one Raft commit)", fmtMs(unaffectedGap(acks, topic, before, victim, killAt)))
	s.metric("retried batches / stored twice", "%d resent after the crash / %d stored twice (idempotent producers)", l.retries, f.duplicates)
	s.metric("acknowledged records", "%d; send → ack p50 %.1f ms, p99 %.1f ms, max %.0f ms", len(acks), l.lat.Summary().P50Ms, l.lat.Summary().P99Ms, l.lat.Summary().MaxMs)
	s.metric("restarted broker back in sync", "%s after restart", fmtMs(rejoin))
	s.note("Committed = below the HW = stored on every in-sync replica. Elections choose only ISR members, so the new leader has every committed record. A batch whose acknowledgement was lost in the crash is resent; every record carries its producer id and sequence and replicas copy whole batches, so the new leader recognises the resend and acknowledges it at the original offsets. See the `idempotence` scenario for the same crash without producer ids.")
	return s
}

func unaffectedGap(acks []ack, topic string, before map[int]proto.Partition, victim int, t time.Time) time.Duration {
	var worst time.Duration
	for p, old := range before {
		if old.Leader != victim {
			worst = max(worst, maxGapAfter(acks, topic, p, t))
		}
	}
	return worst
}

// ---------------------------------------------------------------- zombie leader

// scZombie: freeze a leader past its lease so it is replaced, then let it run
// again. It must not serve as a second leader.
func scZombie(e *env) *Scenario {
	s := newScenario("zombie", "Frozen leader resumes after being replaced (no two active owners)")
	const topic = "zombie"
	_ = e.cl.Meta.CreateTopic(topic, 3, 3)
	_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)
	sampler := sampleLeaders(e.cl, topic)

	ctx, stop := context.WithCancel(context.Background())
	l := &load{}
	for i := range 2 {
		l.run(ctx, e.cl.Meta, topic, fmt.Sprintf("z%d", i), 30, 0, 300)
	}
	time.Sleep(time.Second)
	md, _ := e.cl.Meta.Metadata(time.Second)
	victim := md.Partition(proto.TP{Topic: topic, Partition: 0}).Leader
	oldEpoch := md.Partition(proto.TP{Topic: topic, Partition: 0}).Epoch
	name := fmt.Sprintf("broker%d", victim)
	e.cl.Pause(name)
	fmt.Printf("  paused broker %d\n", victim)
	time.Sleep(2500 * time.Millisecond)
	e.cl.Resume(name)
	// Talk to it immediately, before its first heartbeat can succeed.
	var zr proto.ProduceResp
	zerr := rpc.CallT(e.cl.BrokerAddrs[victim], "/produce", time.Second,
		&proto.ProduceReq{TP: proto.TP{Topic: topic, Partition: 0}, Records: []proto.KV{{Key: "zombie", Value: "zombie:write:1"}}, Acks: -1, TimeoutMs: 500}, &zr)
	time.Sleep(1500 * time.Millisecond)
	stop()
	l.wait()
	sampler.finish()
	md2, _ := e.cl.Meta.Metadata(time.Second)
	_, cerr := e.cl.WaitConverged(topic, 10*time.Second)

	acks, errs := l.snapshot()
	logs, err := readTopic(e.cl, topic)
	f := analyse(logs, acks)
	np := md2.Partition(proto.TP{Topic: topic, Partition: 0})
	s.check("replaced while frozen (new leader, higher epoch)", np.Leader != victim && np.Epoch > oldEpoch, "broker %d epoch %d → broker %d epoch %d", victim, oldEpoch, np.Leader, np.Epoch)
	code := rpc.Code(zerr)
	s.check("resumed zombie refused a write right away", code == proto.ErrLeaseExpired || code == proto.ErrNotLeader || code == proto.ErrStaleEpoch,
		"got %q", code)
	s.check("never two serving leaders for one partition", sampler.maxActive <= 1, "max simultaneous serving leaders = %d over %d samples", sampler.maxActive, sampler.samples)
	s.check("no acknowledged record lost; per-key order kept", err == nil && f.missing == 0 && f.orderViolations == 0 && len(errs) == 0,
		"%d acks; missing=%d order=%d errors=%d", len(acks), f.missing, f.orderViolations, len(errs))
	s.check("zombie rejoined as follower and replicas converged", cerr == nil, "%s", errS(cerr))
	s.check("no duplicates despite the retries around the freeze", f.duplicates == 0, "%d duplicates", f.duplicates)
	s.note("Two independent fences: the broker serves only while its lease (800 ms from the last successful heartbeat *sent*) is valid, and the ownership service waits 1200 ms after the last heartbeat it *received* before electing a replacement. Even if a lease were wrong, followers and AlterISR reject the old epoch, so the zombie could not advance its HW.")
	return s
}

// ---------------------------------------------------------------- consumer groups

// scConsumerGroups: three consumer processes share a topic while records keep
// arriving; one is killed, one joins, one crashes between processing and commit.
func scConsumerGroups(e *env) *Scenario {
	s := newScenario("consumer-groups", "Consumer group: rebalancing, crash and restart, at-least-once")
	const topic, group = "jobs", "workers"
	_ = e.cl.Meta.CreateTopic(topic, 6, 3)
	_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)

	// ~8k records/s for the whole scenario, so every rebalance happens while
	// records are still arriving.
	ctx, stopProd := context.WithCancel(context.Background())
	l := &load{}
	l.runRate(ctx, e.cl.Meta, topic, "jobs", 60, 0, 256, 8000)

	var sinks []string
	startC := func(name string, extra ...string) {
		sink, _ := e.cl.StartConsumer(name, group, topic, extra...)
		sinks = append(sinks, sink)
	}
	for _, n := range []string{"c1", "c2", "c3"} {
		startC(n)
	}
	balanced := waitGroup(e.cl, group, 3, 10*time.Second)
	g0, _ := e.cl.Meta.Describe(group)
	s.check("3 members, 2 partitions each", balanced, "assignment %v", g0.Assignment)
	time.Sleep(1500 * time.Millisecond)

	// Kill c2 (no clean leave): its session must time out.
	g1, _ := e.cl.Meta.Describe(group)
	killAt := time.Now()
	e.cl.Kill("c2")
	ok := waitGroup(e.cl, group, 2, 10*time.Second)
	removed := time.Since(killAt)
	g2, _ := e.cl.Meta.Describe(group)
	resumed := waitProgress(e.cl, group, g1.Assignment["c2"], g1.Offsets, 10*time.Second)
	resumeTime := time.Since(killAt)
	s.check("killed member removed after session timeout; partitions reassigned to the 2 survivors", ok && g2.Generation > g1.Generation,
		"generation %d → %d, assignment %v", g1.Generation, g2.Generation, g2.Assignment)
	s.check("c2's partitions make progress again under new owners", resumed, "partitions %v", g1.Assignment["c2"])

	// A new member joins.
	joinAt := time.Now()
	startC("c4")
	ok = waitGroup(e.cl, group, 3, 10*time.Second)
	joined := time.Since(joinAt)
	g3, _ := e.cl.Meta.Describe(group)
	s.check("joining member gets a balanced share", ok, "assignment %v", g3.Assignment)

	// A member that crashes after processing records but before committing them.
	startC("c5", "-crash-after", "3000")
	crashed := e.cl.WaitExit("c5", 20*time.Second)
	s.check("c5 crashed abruptly after processing 3000 records (work since its last commit is re-delivered)", crashed, "")

	time.Sleep(time.Second)
	stopProd()
	l.wait()
	acks, errs := l.snapshot()
	hws, _ := e.cl.WaitConverged(topic, 10*time.Second)
	caught := waitCommitted(e.cl, group, hws, 30*time.Second)
	for _, n := range []string{"c1", "c3", "c4"} {
		e.cl.Stop(n)
	}
	s.check("group committed up to the end of every partition", caught, "HW %v", hws)

	delivered, err := readSinks(sinks...)
	var missing, dups, total int
	for p, hw := range hws {
		for off := int64(0); off < hw; off++ {
			switch c := delivered[p][off]; {
			case c == 0:
				missing++
			default:
				dups += c - 1
			}
			total++
		}
	}
	s.check("at-least-once: every record in the log was processed by some member", err == nil && missing == 0 && len(errs) == 0,
		"%d records, %d never processed, %d producer errors", total, missing, len(errs))
	gFinal, _ := e.cl.Meta.Describe(group)
	s.check("committed offsets never ahead of the log", offsetsWithin(gFinal.Offsets, hws), "offsets %v", gFinal.Offsets)
	s.metric("records", "%d acknowledged, %d in the log, %d processed in total", len(acks), total, total+dups)
	s.metric("re-deliveries (duplicates)", "%d (%.1f %%): records processed but not committed before a crash or a revocation", dups, 100*float64(dups)/float64(max(total, 1)))
	s.metric("kill → member removed and partitions reassigned", "%s (session timeout 1500 ms)", fmtMs(removed))
	s.metric("kill → its partitions consuming again", "%s", fmtMs(resumeTime))
	s.metric("join → balanced assignment", "%s", fmtMs(joined))
	s.note("Each membership change starts a new generation (a Raft entry); commits from an older generation, or for partitions a member no longer owns, are rejected. A member commits only after flushing its output, so re-delivery is possible (records processed after the last commit) but skipping is not. c5 is the textbook case: 3000 records processed and recorded, none committed, so its successors process them again.")
	return s
}

func waitGroup(cl *cluster.Cluster, group string, members int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		g, err := cl.Meta.Describe(group)
		if err == nil && len(g.Members) == members {
			sizes := []int{}
			for _, m := range g.Members {
				sizes = append(sizes, len(g.Assignment[m]))
			}
			if slices.Max(sizes)-slices.Min(sizes) <= 1 {
				return true
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func waitProgress(cl *cluster.Cluster, group string, parts []int, before map[int]int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		g, err := cl.Meta.Describe(group)
		if err == nil {
			ok := true
			for _, p := range parts {
				ok = ok && g.Offsets[p] > before[p]
			}
			if ok {
				return true
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func waitCommitted(cl *cluster.Cluster, group string, hws map[int]int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		g, err := cl.Meta.Describe(group)
		if err == nil {
			ok := true
			for p, hw := range hws {
				ok = ok && g.Offsets[p] == hw
			}
			if ok {
				return true
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

func offsetsWithin(offsets, hws map[int]int64) bool {
	for p, o := range offsets {
		if o > hws[p] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------- ownership-service failover

// scMetaFailover: kill the Raft leader of the ownership service under load;
// then restart all three nodes and check committed offsets survived.
func scMetaFailover(e *env) *Scenario {
	s := newScenario("meta-failover", "Ownership-service (Raft) leader killed; full restart keeps committed offsets")
	const topic = "meta-load"
	_ = e.cl.Meta.CreateTopic(topic, 6, 3)
	_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)
	ctx, stop := context.WithCancel(context.Background())
	l := &load{}
	l.run(ctx, e.cl.Meta, topic, "mf", 50, 0, 500)
	time.Sleep(time.Second)

	leader := e.cl.MetaLeader()
	st0, _ := e.cl.MetaStatus(leader)
	md0, _ := e.cl.Meta.Metadata(time.Second)
	killAt := time.Now()
	e.cl.Kill(fmt.Sprintf("meta%d", leader))
	var newLeader int
	for time.Since(killAt) < 5*time.Second && newLeader == 0 {
		newLeader = e.cl.MetaLeader()
		time.Sleep(5 * time.Millisecond)
	}
	elected := time.Since(killAt)
	st1, _ := e.cl.MetaStatus(newLeader)
	time.Sleep(1500 * time.Millisecond)
	cerr := e.cl.Meta.CreateTopic("after-failover", 2, 3)
	stop()
	l.wait()
	acks, errs := l.snapshot()
	md, _ := e.cl.Meta.Metadata(time.Second)
	s.check("a new Raft leader was elected with a higher term", newLeader != 0 && newLeader != leader && st1.Term > st0.Term,
		"node %d term %d → node %d term %d in %s", leader, st0.Term, newLeader, st1.Term, fmtMs(elected))
	s.check("brokers kept their leases: producing never failed", len(errs) == 0, "%d acks, %d errors", len(acks), len(errs))
	s.check("no partition changed leader because of the metadata failover", sameEpochs(md0, md, topic), "")
	s.check("metadata writes work under the new leader", cerr == nil, "%s", errS(cerr))

	rerr := e.cl.StartMeta(leader)
	caught := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && !caught; time.Sleep(20 * time.Millisecond) {
		a, e1 := e.cl.MetaStatus(leader)
		b, e2 := e.cl.MetaStatus(newLeader)
		caught = e1 == nil && e2 == nil && a.Version == b.Version && a.Role == "follower"
	}
	s.check("restarted node rejoined as follower and caught up", rerr == nil && caught, "")

	// Durability of committed offsets: stop the whole ownership service.
	// (uses the group from consumer-groups when that scenario ran)
	if _, err := e.cl.Meta.Describe("workers"); err != nil {
		_ = e.cl.Meta.CreateTopic("jobs", 6, 3)
		c := client.NewConsumer(e.cl.Meta, "workers", "jobs", "tmp")
		c.Handle = func(int, proto.Record) {}
		cctx, ccancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_ = c.Run(cctx)
		ccancel()
		_ = e.cl.Meta.CallT("/group/commit", 2*time.Second, &proto.CommitReq{}, &proto.Empty{})
	}
	before, err1 := e.cl.Meta.Describe("workers")
	for id := range e.cl.MetaAddrs {
		e.cl.Kill(fmt.Sprintf("meta%d", id))
	}
	time.Sleep(300 * time.Millisecond)
	for id := range e.cl.MetaAddrs {
		_ = e.cl.StartMeta(id)
	}
	restartAt := time.Now()
	var after *proto.Group
	var err2 error
	for time.Since(restartAt) < 10*time.Second {
		if after, err2 = e.cl.Meta.Describe("workers"); err2 == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	back := time.Since(restartAt)
	s.check("committed consumer offsets identical after restarting all 3 nodes", err1 == nil && err2 == nil && maps.Equal(before.Offsets, after.Offsets) && len(before.Offsets) > 0,
		"%v", after.Offsets)
	herr := e.cl.WaitHealthy(topic, 3, 10*time.Second)
	s.check("cluster healthy again after the full restart", herr == nil, "%s", errS(herr))
	s.metric("Raft leader election after SIGKILL", "%s (election timeout 150–300 ms)", fmtMs(elected))
	s.metric("longest produce pause during the metadata failover", "%s", fmtMs(maxGapAfter(acks, topic, -1, killAt.Add(-time.Second))))
	s.metric("full restart → metadata served again", "%s", fmtMs(back))
	s.note("The data path does not go through the ownership service: brokers only need a heartbeat to succeed within their 800 ms lease. A Raft election takes well under that, so a metadata failover is invisible to producers. A new metadata leader restarts every liveness timer, so it does not mistake the election gap for broker failures.")
	return s
}

func sameEpochs(a, b *proto.Metadata, topic string) bool {
	for _, p := range a.Partitions {
		if q := b.Partition(p.TP); p.TP.Topic == topic && (q == nil || q.Epoch != p.Epoch || q.Leader != p.Leader) {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------- bench

func scBench(e *env) *Scenario {
	s := newScenario("bench", "Throughput: acks, batching and broker fsync")
	t := Table{Title: "1 producer, 200 000 records of ~20 bytes, 6 partitions × 3 replicas",
		Header: []string{"config", "records/s", "send → ack p50", "p99"}}
	run := func(cl *cluster.Cluster, topic, label string, acks, batch int, noIdem ...bool) {
		_ = cl.Meta.CreateTopic(topic, 6, 3)
		_ = cl.WaitHealthy(topic, 3, 5*time.Second)
		p := client.NewProducer(cl.Meta)
		p.Acks, p.MaxBatch = acks, batch
		p.Idempotent = len(noIdem) == 0 || !noIdem[0]
		const n = 200_000
		var lat metrics.Samples
		var failed atomic.Int64
		sem := make(chan struct{}, 5000)
		var wg sync.WaitGroup
		start := time.Now()
		for i := range n {
			sem <- struct{}{}
			t0 := time.Now()
			ch := p.Send(topic, fmt.Sprintf("k%d", i%1000), fmt.Sprintf("v%d", i))
			wg.Add(1)
			go func() {
				defer wg.Done()
				if (<-ch).Err != nil {
					failed.Add(1)
				}
				lat.Add(time.Since(t0))
				<-sem
			}()
		}
		wg.Wait()
		el := time.Since(start)
		p.Close()
		sum := lat.Summary()
		t.Rows = append(t.Rows, []string{label, rate(n, el), fmt.Sprintf("%.1f ms", sum.P50Ms), fmt.Sprintf("%.1f ms", sum.P99Ms)})
		s.check(label+": no failures", failed.Load() == 0, "%d failed", failed.Load())
	}
	run(e.cl, "b-all", "acks=all, batch ≤500 (idempotent, the default)", -1, 500)
	run(e.cl, "b-one", "acks=1, batch ≤500", 1, 500)
	run(e.cl, "b-noidem", "acks=all, batch ≤500, no producer ids", -1, 500, true)
	run(e.cl, "b-nobatch", "acks=all, batch 1", -1, 1)

	for i, mode := range []string{"inline", "group"} {
		fs := cluster.New(e.bin, filepath.Join(e.work, "fsync-"+mode), 3, 7950+30*i, "-fsync", "-fsync-mode="+mode)
		*e.clusters = append(*e.clusters, fs)
		if err := fs.StartAll(); err == nil {
			run(fs, "b-fsync", "acks=all, batch ≤500, broker fsync "+mode, -1, 500)
			if mode == "group" {
				run(fs, "b-fsync-big", "acks=all, batch ≤2000, broker fsync group", -1, 2000)
			}
			fs.StopAll()
		}
	}
	s.table(t)

	// Consumer throughput over the 50k-record topic.
	var got atomic.Int64
	c := client.NewConsumer(e.cl.Meta, "bench-reader", "b-all", "r1")
	c.Handle = func(int, proto.Record) { got.Add(1) }
	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	go func() { _ = c.Run(ctx) }()
	for got.Load() < 200_000 && time.Since(start) < 20*time.Second {
		time.Sleep(10 * time.Millisecond)
	}
	el := time.Since(start)
	cancel()
	s.metric("consumer throughput (1 member, 6 partitions)", "%s", rate(int(got.Load()), el))
	return s
}
