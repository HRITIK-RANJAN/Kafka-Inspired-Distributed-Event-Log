package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"time"

	"kafkalog/internal/assignor"
	"kafkalog/internal/client"
	"kafkalog/internal/cluster"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// ---------------------------------------------------------------- idempotence

// scIdempotence: the same leader crash with and without producer ids. Also
// replays a batch by hand against the live leader and after a failover.
func scIdempotence(e *env) *Scenario {
	s := newScenario("idempotence", "Idempotent producer: resent batches are stored once, even across a leader crash")
	_ = e.cl.Meta.CreateTopic("idem", 3, 3)
	_ = e.cl.WaitHealthy("idem", 3, 5*time.Second)

	// 1. Replay a batch by hand.
	tp := proto.TP{Topic: "idem", Partition: 0}
	md, _ := e.cl.Meta.Metadata(time.Second)
	leader := md.Partition(tp).Leader
	send := func(addr string, pid, seq int64, vals ...string) (*proto.ProduceResp, error) {
		var kvs []proto.KV
		for _, v := range vals {
			kvs = append(kvs, proto.KV{Key: "k", Value: v})
		}
		var resp proto.ProduceResp
		err := rpc.CallT(addr, "/produce", 5*time.Second, &proto.ProduceReq{TP: tp, Records: kvs, Acks: -1, TimeoutMs: 3000, ProducerID: pid, BaseSeq: seq}, &resp)
		return &resp, err
	}
	addr := md.BrokerAddr(leader)
	first, err1 := send(addr, 4242, 0, "hand:k:1", "hand:k:2", "hand:k:3")
	again, err2 := send(addr, 4242, 0, "hand:k:1", "hand:k:2", "hand:k:3")
	s.check("a batch sent twice is acknowledged twice but stored once, at the same offsets",
		err1 == nil && err2 == nil && !first.Duplicate && again.Duplicate && first.BaseOffset == again.BaseOffset,
		"first base %d, resend base %d (duplicate=%v)", first.BaseOffset, again.BaseOffset, again.Duplicate)
	_, gapErr := send(addr, 4242, 50, "hand:k:9")
	s.check("a sequence gap is refused", rpc.Code(gapErr) == proto.ErrOutOfOrderSeq, "got %q", rpc.Code(gapErr))
	e.cl.Kill(fmt.Sprintf("broker%d", leader))
	var after *proto.ProduceResp
	var rerr error
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		md2, err := e.cl.Meta.Metadata(time.Second)
		if err != nil {
			continue
		}
		if pm := md2.Partition(tp); pm.Leader > 0 && pm.Leader != leader {
			if after, rerr = send(md2.BrokerAddr(pm.Leader), 4242, 0, "hand:k:1", "hand:k:2", "hand:k:3"); rerr == nil {
				break
			}
		}
	}
	ok := rerr == nil && after != nil && after.Duplicate && after.BaseOffset == first.BaseOffset
	base := int64(-1)
	if after != nil {
		base = after.BaseOffset
	}
	s.check("after the leader crashed, the new leader still recognises the resend (state is rebuilt from the replicated log)",
		ok, "base %d duplicate=%v err=%v", base, after != nil && after.Duplicate, rerr)
	_ = e.cl.StartBroker(leader)
	_, _ = e.cl.WaitConverged("idem", 15*time.Second)

	// 2. Lost acknowledgements under load, with and without producer ids.
	type run struct {
		mode                   string
		acks, dups, lost, errs int
		retries, suppressed    int64
	}
	var runs []run
	for _, idem := range []bool{false, true} {
		topic := fmt.Sprintf("idem-load-%v", idem)
		_ = e.cl.Meta.CreateTopic(topic, 6, 3)
		_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)
		ctx, stop := context.WithCancel(context.Background())
		l := &load{NoIdempotence: !idem}
		for i := range 3 {
			l.run(ctx, e.cl.Meta, topic, fmt.Sprintf("i%d", i), 50, 0, 500)
		}
		time.Sleep(1000 * time.Millisecond)
		for _, a := range e.cl.BrokerAddrs { // 20 % of produces are stored but never acknowledged
			_ = client.SetFaults(a, rpc.Faults{LoseAckPct: 20})
		}
		time.Sleep(5 * time.Second)
		for _, a := range e.cl.BrokerAddrs {
			_ = client.SetFaults(a, rpc.Faults{})
		}
		time.Sleep(time.Second)
		stop()
		l.wait()
		_, _ = e.cl.WaitConverged(topic, 15*time.Second)
		acks, errs := l.snapshot()
		logs, _ := readTopic(e.cl, topic)
		f := analyse(logs, acks)
		mode := "without producer ids (at-least-once)"
		if idem {
			mode = "with producer ids (idempotent)"
		}
		runs = append(runs, run{mode, len(acks), f.duplicates, f.missing + f.wrongOffset, len(errs), l.retries, l.suppressed})
		if idem {
			s.check("idempotent producers: every lost acknowledgement was followed by a recognised resend; no duplicates, nothing lost, order kept",
				f.duplicates == 0 && f.missing == 0 && f.wrongOffset == 0 && f.orderViolations == 0 && len(errs) == 0 && l.suppressed > 0,
				"%d acks, %d duplicates, %d lost, %d resends recognised", len(acks), f.duplicates, f.missing, l.suppressed)
		} else {
			s.check("without producer ids the same resends are stored twice (at-least-once), still nothing lost", f.missing == 0 && f.wrongOffset == 0 && len(errs) == 0 && f.duplicates > 0,
				"%d acks, %d duplicates, %d lost", len(acks), f.duplicates, f.missing)
		}
	}
	t := Table{Title: "20 % of produce acknowledgements lost for 5 s under 3 producers running flat out", Header: []string{"producers", "acknowledged", "stored twice", "lost", "batches resent", "resends recognised"}}
	for _, r := range runs {
		t.Rows = append(t.Rows, []string{r.mode, fmt.Sprint(r.acks), fmt.Sprint(r.dups), fmt.Sprint(r.lost), fmt.Sprint(r.retries), fmt.Sprint(r.suppressed)})
	}
	s.table(t)
	s.metric("duplicate batches suppressed by the brokers (all runs)", "%d", e.cl.SumCounter("duplicate_batches"))
	s.note("Idempotence needs two things. Every record carries its producer id and sequence, so a leader can tell a resend from a new batch; and replicas copy only whole batches, so a replica that becomes leader holds either all of a batch or none of it. Losing an acknowledgement (here injected with `klctl loseacks`) is how a crash, a timeout or a dropped connection makes a producer resend a batch that is already stored. The leader-failure scenario shows the same thing during a real SIGKILL of a leader.")
	return s
}

// ---------------------------------------------------------------- assignors

// scAssignors: how many partitions each strategy moves when members come and go.
func scAssignors(e *env) *Scenario {
	s := newScenario("assignors", "Partition assignment strategies: range, round-robin, sticky")
	const topic, parts = "assign", 12
	_ = e.cl.Meta.CreateTopic(topic, parts, 3)
	_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)

	t := Table{Title: fmt.Sprintf("Partitions that change owner (%d partitions)", parts),
		Header: []string{"strategy", "1→2 members", "2→3", "3→4", "4→3 (one leaves)", "total moved", "balanced at every step"}}
	totals := map[string]int{}
	steps := []string{"m1", "m2", "m3", "m4"}
	for _, name := range []string{assignor.Range, assignor.RoundRobin, assignor.Sticky} {
		group := "assign-" + name
		prev := map[int]string{}
		moved := []string{}
		balanced := true
		total := 0
		owner := func() map[int]string {
			g, err := e.cl.Meta.Describe(group)
			out := map[int]string{}
			if err == nil {
				for m, ps := range g.Assignment {
					for _, p := range ps {
						out[p] = m
					}
				}
				sizes := []int{}
				for _, m := range g.Members {
					sizes = append(sizes, len(g.Assignment[m]))
				}
				if len(sizes) > 0 && slices.Max(sizes)-slices.Min(sizes) > 1 {
					balanced = false
				}
			}
			return out
		}
		count := func() int {
			cur := owner()
			n := 0
			for p, m := range cur {
				if prev[p] != "" && prev[p] != m {
					n++
				}
			}
			prev = cur
			return n
		}
		for i, m := range steps {
			var ms proto.MemberState
			_ = e.cl.Meta.CallT("/group/join", 3*time.Second, &proto.JoinReq{Group: group, Topic: topic, Member: m, Assignor: name}, &ms)
			if i == 0 {
				prev = owner()
				continue
			}
			n := count()
			moved = append(moved, fmt.Sprint(n))
			total += n
		}
		_ = e.cl.Meta.CallT("/group/leave", 3*time.Second, &proto.LeaveReq{Group: group, Member: "m2"}, &proto.Empty{})
		n := count()
		moved = append(moved, fmt.Sprint(n))
		total += n
		totals[name] = total
		t.Rows = append(t.Rows, append(append([]string{name}, moved...), fmt.Sprint(total), fmt.Sprint(balanced)))
		s.check(name+": every partition owned exactly once and sizes differ by at most 1 at every step", balanced && len(prev) == parts, "%d partitions assigned", len(prev))
	}
	s.table(t)
	s.check("sticky moves strictly fewer partitions than range and round-robin", totals[assignor.Sticky] < totals[assignor.Range] && totals[assignor.Sticky] < totals[assignor.RoundRobin],
		"range %d, round-robin %d, sticky %d", totals[assignor.Range], totals[assignor.RoundRobin], totals[assignor.Sticky])
	s.metric("partitions moved over the whole sequence", "range %d, round-robin %d, sticky %d", totals[assignor.Range], totals[assignor.RoundRobin], totals[assignor.Sticky])
	s.note("Every membership change starts a new generation, so every commit from the previous generation is refused; but a consumer that keeps a partition across the change keeps its position and continues there. Fewer moved partitions means fewer consumers that have to start over from a committed offset (and re-process what they had read since the last commit). Sticky keeps what balance allows; a leave moves exactly the leaver's partitions.")
	return s
}

// ---------------------------------------------------------------- backpressure

type stallResult struct {
	maxUncommitted    int64
	backpressure      int64
	producerErrors    int
	lost, dups, order int
	acks              int
	bpRejected        int64
}

// runStall freezes one broker while producers run flat out against a cluster
// whose brokers bound the uncommitted tail at limit records per partition.
func runStall(e *env, name string, base int, limit int64) stallResult {
	var res stallResult
	cl := cluster.New(e.bin, filepath.Join(e.work, name), 3, base, "-max-uncommitted", fmt.Sprint(limit), "-lag-max", "6s")
	*e.clusters = append(*e.clusters, cl)
	if err := cl.StartAll(); err != nil {
		return res
	}
	defer cl.StopAll()
	const topic = "bp"
	_ = cl.Meta.CreateTopic(topic, 2, 3) // two partitions on three brokers: one broker leads nothing
	_ = cl.WaitHealthy(topic, 3, 5*time.Second)
	time.Sleep(500 * time.Millisecond)

	ctx, stop := context.WithCancel(context.Background())
	l := &load{Acks: 1} // acks=all producers already wait for the HW; acks=1 producers do not
	for i := range 2 {
		l.run(ctx, cl.Meta, topic, fmt.Sprintf("b%d", i), 50, 0, 3000)
	}
	// Sample how far each leader's log runs ahead of its high watermark.
	samplerDone := make(chan struct{})
	samplerStop := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for {
			select {
			case <-samplerStop:
				return
			case <-time.After(30 * time.Millisecond):
			}
			for id := range cl.BrokerAddrs {
				if st, err := cl.BrokerStatus(id, false, 0); err == nil {
					for _, r := range st.Replicas {
						if r.Role == "leader" {
							res.maxUncommitted = max(res.maxUncommitted, r.LEO-r.HW)
						}
					}
				}
			}
		}
	}()
	time.Sleep(1500 * time.Millisecond)
	md, _ := cl.Meta.Metadata(time.Second)
	// Freeze the broker that leads nothing: it is a follower of both partitions, so
	// no leadership changes and the only effect is a stuck high watermark.
	victim, least := 1, 1<<30
	for id := range cl.BrokerAddrs {
		if n := leaderCounts(md, topic)[id]; n < least {
			victim, least = id, n
		}
	}
	cl.Pause(fmt.Sprintf("broker%d", victim))
	time.Sleep(4 * time.Second) // shorter than lag-max: the ISR does not shrink, the HW stays stuck
	cl.Resume(fmt.Sprintf("broker%d", victim))
	time.Sleep(3 * time.Second)
	stop()
	l.wait()
	close(samplerStop)
	<-samplerDone
	_, _ = cl.WaitConverged(topic, 20*time.Second)
	acks, errs := l.snapshot()
	logs, _ := readTopic(cl, topic)
	f := analyse(logs, acks)
	res.acks, res.producerErrors = len(acks), len(errs)
	res.lost, res.dups, res.order = f.missing+f.wrongOffset, f.duplicates, f.orderViolations
	res.backpressure = l.backpressure
	res.bpRejected = cl.SumCounter("backpressure_rejections")
	return res
}

// scBackpressure: bounded uncommitted tail on the leader, bounded unacked
// window in the consumer.
func scBackpressure(e *env) *Scenario {
	s := newScenario("backpressure", "Bounded queues and backpressure")
	const limit = 3000
	bounded := runStall(e, "bp-bounded", 8100, limit)
	unbounded := runStall(e, "bp-unbounded", 8130, 1_000_000_000)
	s.check("with the bound, no leader ever ran more than the limit + one batch ahead of its HW", bounded.maxUncommitted > 0 && bounded.maxUncommitted <= limit+500,
		"max uncommitted %d (limit %d, batches ≤ 500)", bounded.maxUncommitted, limit)
	s.check("producers were told to back off (Backpressure answers), waited, and carried on", bounded.backpressure > 0 && bounded.producerErrors == 0,
		"%d backpressure waits, %d producer errors", bounded.backpressure, bounded.producerErrors)
	s.check("backpressure lost and duplicated nothing", bounded.lost == 0 && bounded.dups == 0 && bounded.order == 0,
		"%d acks, lost=%d duplicates=%d order=%d", bounded.acks, bounded.lost, bounded.dups, bounded.order)
	s.check("without the bound the uncommitted tail grows far beyond it (control run)", unbounded.maxUncommitted > 3*bounded.maxUncommitted,
		"%d uncommitted records vs %d", unbounded.maxUncommitted, bounded.maxUncommitted)
	s.table(Table{Title: "One follower frozen for 4 s under 2 acks=1 producers running flat out (2 partitions × 3 replicas)",
		Header: []string{"leader limit", "max uncommitted (LEO − HW)", "backpressure answers", "producer waits", "acknowledged", "lost"},
		Rows: [][]string{
			{fmt.Sprint(limit), fmt.Sprint(bounded.maxUncommitted), fmt.Sprint(bounded.bpRejected), fmt.Sprint(bounded.backpressure), fmt.Sprint(bounded.acks), fmt.Sprint(bounded.lost)},
			{"unbounded", fmt.Sprint(unbounded.maxUncommitted), fmt.Sprint(unbounded.bpRejected), fmt.Sprint(unbounded.backpressure), fmt.Sprint(unbounded.acks), fmt.Sprint(unbounded.lost)},
		}})

	// Consumer side: a slow consumer with a rarely committing path.
	cl := cluster.New(e.bin, filepath.Join(e.work, "bp-consumer"), 3, 8160)
	*e.clusters = append(*e.clusters, cl)
	if err := cl.StartAll(); err == nil {
		defer cl.StopAll()
		_ = cl.Meta.CreateTopic("slow", 2, 3)
		_ = cl.WaitHealthy("slow", 3, 5*time.Second)
		l := &load{}
		l.run(context.Background(), cl.Meta, "slow", "s", 50, 20000, 3000)
		l.wait()
		sizes := map[int]int{}
		for _, limit := range []int{0, 500} {
			name := fmt.Sprintf("slow%d", limit)
			if _, err := cl.StartConsumer(name, "g-"+name, "slow", "-process-delay", "300us", "-commit-interval", "2s", "-max-unacked", strconv.Itoa(limit)); err != nil {
				continue
			}
			time.Sleep(3500 * time.Millisecond)
			cl.Stop(name)
			sizes[limit] = parseMaxUnacked(filepath.Join(cl.Dir, name+".log"))
		}
		s.check("consumer with -max-unacked 500 never had more than 500 delivered-but-uncommitted records on a partition", sizes[500] > 0 && sizes[500] <= 500,
			"max %d (cap 500)", sizes[500])
		s.check("the same consumer without the cap lets the window grow past it", sizes[0] > 500, "max %d", sizes[0])
		s.metric("slow consumer (300 µs per record, commits every 2 s)", "largest delivered-but-uncommitted window: %d without a cap, %d with -max-unacked 500", sizes[0], sizes[500])
	}
	s.note("acks=all producers wait for the HW, so their uncommitted tail is already bounded by their one in-flight batch per partition; acks=1 producers do not wait, so a stalled ISR lets the tail grow until the leader says no. The leader refuses new batches once LEO − HW reaches its limit, answering Backpressure with a retry hint; the producer waits that long and resends the same batch (same sequence numbers, so no duplicate), and its own bounded per-partition queue blocks the sender when a partition cannot keep up. In the control run the same freeze lets the uncommitted tail grow until the follower returns. The consumer cap bounds how much work a crash can force the next owner to redo.")
	return s
}

var maxUnackedRE = regexp.MustCompile(`max delivered-but-uncommitted on one partition: (\d+)`)

func parseMaxUnacked(path string) int {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	m := maxUnackedRE.FindAllStringSubmatch(string(data), -1)
	if len(m) == 0 {
		return 0
	}
	n, _ := strconv.Atoi(m[len(m)-1][1])
	return n
}

// ---------------------------------------------------------------- retention

// scRetention: segment rolling and retention on a dedicated cluster.
func scRetention(e *env) *Scenario {
	s := newScenario("retention", "Segments, retention and recovery of a trimmed log")
	const retention, segment = 400_000, 65_536
	cl := cluster.New(e.bin, filepath.Join(e.work, "retention"), 3, 8200,
		"-segment-bytes", strconv.Itoa(segment), "-retention-bytes", strconv.Itoa(retention), "-maintenance", "200ms")
	*e.clusters = append(*e.clusters, cl)
	if err := cl.StartAll(); err != nil {
		s.check("cluster started", false, "%v", err)
		return s
	}
	defer cl.StopAll()
	const topic = "ret"
	_ = cl.Meta.CreateTopic(topic, 3, 3)
	_ = cl.WaitHealthy(topic, 3, 5*time.Second)

	l := &load{}
	l.run(context.Background(), cl.Meta, topic, "r1", 100, 200_000, 4000)
	l.run(context.Background(), cl.Meta, topic, "r2", 100, 200_000, 4000)
	l.wait()
	acks, errs := l.snapshot()
	s.check("400 000 records acknowledged", len(acks) == 400_000 && len(errs) == 0, "%d acks, %d errors", len(acks), len(errs))
	hws, cerr := cl.WaitConverged(topic, 30*time.Second)
	s.check("replicas converged (compared from the highest log start)", cerr == nil, "%s", errS(cerr))

	type snap struct {
		start, leo, hw int64
		segs           int
		bytes          int64
	}
	collect := func() map[string]snap {
		out := map[string]snap{}
		for id := range cl.BrokerAddrs {
			if st, err := cl.BrokerStatus(id, false, 0); err == nil {
				for _, r := range st.Replicas {
					if r.TP.Topic == topic {
						out[fmt.Sprintf("%s@broker%d", r.TP, id)] = snap{r.LogStart, r.LEO, r.HW, r.Segments, r.Bytes}
					}
				}
			}
		}
		return out
	}
	var cur map[string]snap
	settled := false
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline) && !settled; time.Sleep(200 * time.Millisecond) {
		cur = collect()
		settled = len(cur) == 9
		for _, v := range cur {
			if v.bytes > retention+segment {
				settled = false
			}
		}
	}
	allTrimmed, bounded, maxSegs := true, true, 0
	var diskNow int64
	for _, v := range cur {
		allTrimmed = allTrimmed && v.start > 0
		bounded = bounded && v.bytes <= retention+segment
		maxSegs = max(maxSegs, v.segs)
		diskNow += v.bytes
	}
	s.check("every replica rolled segments and deleted the oldest ones (log start > 0)", settled && allTrimmed, "%d replicas inspected", len(cur))
	s.check("every replica's log is within the byte limit (+ one segment)", settled && bounded, "limit %d + segment %d; largest log has %d segments", retention, segment, maxSegs)
	t := Table{Title: "Replicas after retention", Header: []string{"replica", "log start", "LEO", "segments", "bytes"}}
	for _, k := range slices.Sorted(maps.Keys(cur)) {
		v := cur[k]
		t.Rows = append(t.Rows, []string{k, fmt.Sprint(v.start), fmt.Sprint(v.leo), fmt.Sprint(v.segs), fmt.Sprint(v.bytes)})
	}
	s.table(t)

	// A new consumer group starts behind the log start: it must begin at the earliest retained record.
	sink, _ := cl.StartConsumer("late", "late-group", topic)
	md, _ := cl.Meta.Metadata(time.Second)
	want := int64(0)
	startOf := map[int]int64{}
	for _, pm := range md.Partitions {
		if pm.TP.Topic != topic {
			continue
		}
		if st, err := cl.BrokerStatus(pm.Leader, false, 0); err == nil {
			for _, r := range st.Replicas {
				if r.TP == pm.TP {
					startOf[pm.TP.Partition] = r.LogStart
					want += r.HW - r.LogStart
				}
			}
		}
	}
	waitCommitted(cl, "late-group", hws, 30*time.Second)
	cl.Stop("late")
	d, _ := readSinks(sink)
	got, earliestOK := int64(0), true
	for p, offs := range d {
		got += int64(len(offs))
		lo := int64(1 << 62)
		for o := range offs {
			lo = min(lo, o)
		}
		earliestOK = earliestOK && lo >= startOf[p]
	}
	s.check("a group that starts behind the log start is moved to the earliest retained record and reads everything after it", earliestOK && got >= want && got <= want+int64(len(hws))*2000,
		"processed %d distinct offsets, retained %d", got, want)

	// Restart a broker: it recovers its segments, indexes, epochs and HW from disk.
	before := collect()
	cl.Kill("broker2")
	time.Sleep(500 * time.Millisecond)
	_ = cl.StartBroker(2)
	_, rerr := cl.WaitConverged(topic, 30*time.Second)
	after := collect()
	same := rerr == nil && len(after) == len(before)
	for k, v := range before {
		if a, ok := after[k]; ok && a.leo != v.leo {
			same = false
		}
	}
	s.check("a restarted broker recovers its trimmed log and converges with the others", same, "%s", errS(rerr))
	var written float64 // bytes per replica if nothing had been deleted: LEO × average frame size
	for _, v := range cur {
		if v.leo > v.start {
			written += float64(v.leo) * float64(v.bytes) / float64(v.leo-v.start)
		}
	}
	s.metric("data written vs kept on disk", "≈ %.1f MB written per replica-set × 3 replicas; %.2f MB kept in total (limit %d KB per replica)", written/3/1e6, float64(diskNow)/1e6, retention/1000)
	s.metric("segments deleted (all brokers)", "%d", cl.SumCounter("segments_deleted"))
	s.note("Records are framed with a CRC, so recovery after a crash keeps everything up to the first torn frame. The log is a directory of segments with a sparse index (one entry per 4 KB); retention deletes whole oldest segments only, never the active one and never anything at or above the high watermark, so only committed data is ever removed. A follower that fell behind the leader's log start resets to it (integration test `TestFollowerBehindRetentionResetsAndConverges`).")
	return s
}

// ---------------------------------------------------------------- network partition

// scNetworkPartition: software isolation (the process keeps running but cannot
// talk) of a partition leader and of the ownership service's Raft leader.
func scNetworkPartition(e *env) *Scenario {
	s := newScenario("network-partition", "Network partitions: an isolated leader broker and an isolated Raft leader")
	const topic = "np"
	_ = e.cl.Meta.CreateTopic(topic, 6, 3)
	_ = e.cl.WaitHealthy(topic, 3, 5*time.Second)
	sampler := sampleLeaders(e.cl, topic)
	ctx, stop := context.WithCancel(context.Background())
	l := &load{}
	for i := range 3 {
		l.runRate(ctx, e.cl.Meta, topic, fmt.Sprintf("n%d", i), 50, 0, 500, 3000)
	}
	time.Sleep(1500 * time.Millisecond)

	// 1. Isolate the busiest leader broker.
	md, _ := e.cl.Meta.Metadata(time.Second)
	victim := busiestLeader(md, topic)
	vaddr := e.cl.BrokerAddrs[victim]
	oldEpochs := map[int]uint64{}
	for _, p := range md.Partitions {
		if p.TP.Topic == topic && p.Leader == victim {
			oldEpochs[p.TP.Partition] = p.Epoch
		}
	}
	cutAt := time.Now()
	_ = client.SetFaults(vaddr, rpc.Faults{Isolated: true})
	var replacedAt time.Time
	for time.Since(cutAt) < 8*time.Second {
		md2, err := e.cl.Meta.Metadata(time.Second)
		if err == nil && leaderCounts(md2, topic)[victim] == 0 {
			replacedAt = time.Now()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	// While isolated the broker still runs: its lease must have run out.
	time.Sleep(500 * time.Millisecond)
	leaseValid := true
	if m, err := client.Metrics(vaddr); err == nil {
		if g, ok := m["gauges"].(map[string]any); ok {
			leaseValid, _ = g["leaseValid"].(bool)
		}
	}
	s.check("isolated leader broker was replaced by in-sync followers", !replacedAt.IsZero(), "%d partitions moved in %s", len(oldEpochs), fmtMs(replacedAt.Sub(cutAt)))
	s.check("the isolated broker, still running, let its lease expire and stopped serving as leader", !leaseValid, "leaseValid=%v", leaseValid)
	time.Sleep(1500 * time.Millisecond)
	_ = client.SetFaults(vaddr, rpc.Faults{})
	healAt := time.Now()
	time.Sleep(2 * time.Second)

	// 2. Isolate the ownership service's Raft leader.
	leader := e.cl.MetaLeader()
	st0, _ := e.cl.MetaStatus(leader)
	laddr := e.cl.MetaAddrs[leader]
	_ = client.SetFaults(laddr, rpc.Faults{Isolated: true})
	isoAt := time.Now()
	var newLeader int
	for time.Since(isoAt) < 5*time.Second && newLeader == 0 {
		for id := range e.cl.MetaAddrs {
			if id == leader {
				continue
			}
			if st, err := e.cl.MetaStatus(id); err == nil && st.Role == "leader" {
				newLeader = id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	elected := time.Since(isoAt)
	st1, _ := e.cl.MetaStatus(newLeader)
	time.Sleep(1500 * time.Millisecond)
	// The isolated node believed it was leader until its quorum check failed.
	var isolatedRole string
	if m, err := client.Metrics(laddr); err == nil {
		if g, ok := m["gauges"].(map[string]any); ok {
			isolatedRole, _ = g["raftRole"].(string)
		}
	}
	_ = client.SetFaults(laddr, rpc.Faults{})
	rejoined := false
	for deadline := time.Now().Add(6 * time.Second); time.Now().Before(deadline) && !rejoined; time.Sleep(50 * time.Millisecond) {
		a, e1 := e.cl.MetaStatus(leader)
		b, e2 := e.cl.MetaStatus(newLeader)
		rejoined = e1 == nil && e2 == nil && a.Role == "follower" && a.Term == b.Term && a.Version == b.Version
	}
	s.check("the majority elected a new Raft leader in a higher term", newLeader != 0 && newLeader != leader && st1.Term > st0.Term,
		"node %d term %d → node %d term %d in %s", leader, st0.Term, newLeader, st1.Term, fmtMs(elected))
	s.check("the isolated Raft leader stepped down (CheckQuorum)", isolatedRole != "leader", "role %q", isolatedRole)
	s.check("after healing it rejoined as a follower in the new term and caught up", rejoined, "")

	time.Sleep(time.Second)
	stop()
	l.wait()
	sampler.finish()
	_, cerr := e.cl.WaitConverged(topic, 15*time.Second)
	acks, errs := l.snapshot()
	logs, _ := readTopic(e.cl, topic)
	f := analyse(logs, acks)
	s.check("never two serving leaders for one partition", sampler.maxActive <= 1, "max %d over %d samples", sampler.maxActive, sampler.samples)
	s.check("no acknowledged record lost, none stored twice, per-key order kept", f.missing == 0 && f.wrongOffset == 0 && f.duplicates == 0 && f.orderViolations == 0 && len(errs) == 0,
		"%d acks; lost=%d duplicates=%d order=%d errors=%d", len(acks), f.missing, f.duplicates, f.orderViolations, len(errs))
	s.check("after healing, replicas converged", cerr == nil, "%s", errS(cerr))
	var worst time.Duration
	for p := range oldEpochs {
		worst = max(worst, maxGapAfter(acks, topic, p, cutAt.Add(-time.Second)))
	}
	s.metric("isolated leader broker → replaced", "%s", fmtMs(replacedAt.Sub(cutAt)))
	s.metric("longest produce pause on its partitions", "%s", fmtMs(worst))
	s.metric("healed broker back as follower", "%s after healing", fmtMs(time.Since(healAt)))
	s.metric("isolated Raft leader → new leader", "%s", fmtMs(elected))
	s.note("Isolation is software fault injection (klctl isolate): the process keeps running, its outgoing calls fail and its incoming connections are closed, like a cut network cable. That is different from SIGKILL (the process is gone) and SIGSTOP (it cannot even run). A broker that cannot reach the ownership service lets its lease expire and stops leading before the service elects a replacement; an isolated Raft leader steps down when it loses contact with a majority.")
	return s
}
