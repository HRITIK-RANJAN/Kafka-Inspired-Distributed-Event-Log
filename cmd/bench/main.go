// Command bench runs the repeated measurements behind the graphs in
// experiments/. It starts its own cluster of real processes, repeats every
// configuration, and writes one CSV per experiment plus a summary with means
// and standard deviations. scripts/plot.py turns the CSVs into graphs.
//
//	bench -only throughput          # acks × producers × idempotence
//	bench -only rebalance           # join | leave | crash | pause × consumers: rebalance time, drain rate
//	bench -only failover            # partition-leader and Raft-leader SIGKILL: detection, produce pause
//	bench                           # all of them
//
// Quick run: bench -repeat 1 -consumers 3 -failures crash,leave
package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/cluster"
	"kafkalog/internal/metrics"
	"kafkalog/internal/proto"
	"kafkalog/internal/verify"
)

type benv struct {
	bin, out string
	repeat   int
	cl       *cluster.Cluster
	work     string
}

func main() {
	binDir := flag.String("bin", "bin", "directory with metad, broker, consumer binaries")
	out := flag.String("out", "experiments", "output directory for CSV files")
	only := flag.String("only", "", "comma-separated experiments: throughput, rebalance, failover (default all)")
	repeat := flag.Int("repeat", 3, "runs per configuration")
	consumers := flag.String("consumers", "2,3,4,6", "consumer counts for the rebalance experiment")
	failures := flag.String("failures", "join,leave,crash,pause", "membership changes for the rebalance experiment")
	flag.Parse()

	abs, _ := filepath.Abs(*binDir)
	for _, b := range []string{"metad", "broker", "consumer"} {
		if _, err := os.Stat(filepath.Join(abs, b)); err != nil {
			log.Fatalf("%s missing — run `make build` first", b)
		}
	}
	work, err := os.MkdirTemp("", "kafkalog-bench-")
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		log.Fatal(err)
	}
	cl := cluster.New(abs, filepath.Join(work, "cluster"), 3, 8300)
	if err := cl.StartAll(); err != nil {
		log.Fatal(err)
	}
	defer cl.StopAll()
	b := &benv{bin: abs, out: *out, repeat: *repeat, cl: cl, work: work}
	fmt.Println("logs and data under", work)

	want := map[string]bool{}
	for _, n := range strings.Split(*only, ",") {
		if n != "" {
			want[n] = true
		}
	}
	run := func(name string, fn func()) {
		if len(want) == 0 || want[name] {
			fmt.Printf("\n=== %s\n", name)
			fn()
		}
	}
	run("throughput", b.throughput)
	run("rebalance", func() { b.rebalance(ints(*consumers), strings.Split(*failures, ",")) })
	run("failover", b.failover)
}

func ints(s string) []int {
	var out []int
	for _, p := range strings.Split(s, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil {
			out = append(out, n)
		}
	}
	return out
}

// ---------------------------------------------------------------- CSV helpers

type table struct {
	header []string
	rows   [][]string
}

func (t *table) add(vals ...any) {
	row := make([]string, len(vals))
	for i, v := range vals {
		switch x := v.(type) {
		case float64:
			if math.IsNaN(x) {
				row[i] = ""
			} else {
				row[i] = strconv.FormatFloat(x, 'f', 1, 64)
			}
		default:
			row[i] = fmt.Sprint(v)
		}
	}
	t.rows = append(t.rows, row)
}

func (t *table) write(path string) {
	f, err := os.Create(path)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write(t.header)
	_ = w.WriteAll(t.rows)
	w.Flush()
	fmt.Println("wrote", path)
}

func mean(xs []float64) float64 {
	n, s := 0, 0.0
	for _, x := range xs {
		if !math.IsNaN(x) {
			s += x
			n++
		}
	}
	if n == 0 {
		return math.NaN()
	}
	return s / float64(n)
}

func std(xs []float64) float64 {
	m, n, s := mean(xs), 0, 0.0
	for _, x := range xs {
		if !math.IsNaN(x) {
			s += (x - m) * (x - m)
			n++
		}
	}
	if n < 2 {
		return 0
	}
	return math.Sqrt(s / float64(n-1))
}

// ---------------------------------------------------------------- load helpers

type ackAt struct {
	partition int
	offset    int64
	value     string
	at        time.Time
}

type sender struct {
	mu   sync.Mutex
	acks []ackAt
	errs atomic.Int64
	wg   sync.WaitGroup
	p    *client.Producer
}

// balancedKeys returns perPartition keys for each of the 6 partitions, interleaved, so
// the workload loads every partition equally. (An arbitrary set such as k0..k63
// hashes unevenly: two partitions got 1.5x the mean and, with one consumer per
// partition, the hottest partition set the drain time.)
func balancedKeys(perPartition int) []string {
	const partitions = 6
	byPart := make([][]string, partitions)
	for i := 0; ; i++ {
		k := fmt.Sprintf("k%d", i)
		p := client.PartitionFor(k, partitions)
		if len(byPart[p]) < perPartition {
			byPart[p] = append(byPart[p], k)
		}
		full := true
		for _, l := range byPart {
			full = full && len(l) == perPartition
		}
		if full {
			break
		}
	}
	var keys []string
	for j := 0; j < perPartition; j++ {
		for p := range byPart {
			keys = append(keys, byPart[p][j])
		}
	}
	return keys
}

// startSender sends keyed records at perSec (0 = flat out) until ctx ends.
func startSender(ctx context.Context, meta *client.Meta, topic, name string, perSec int) *sender {
	s := &sender{p: client.NewProducer(meta)}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		sem := make(chan struct{}, 1000)
		var inflight sync.WaitGroup
		seq := map[string]int{}
		keys := balancedKeys(12)
		start := time.Now()
		for i := 0; ctx.Err() == nil; i++ {
			if perSec > 0 {
				if ahead := time.Duration(i)*time.Second/time.Duration(perSec) - time.Since(start); ahead > 0 {
					time.Sleep(ahead)
				}
			}
			key := keys[i%len(keys)]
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
				s.acks = append(s.acks, ackAt{r.TP.Partition, r.Offset, value, time.Now()})
				s.mu.Unlock()
			}()
		}
		inflight.Wait()
		s.p.Close()
	}()
	return s
}

func (s *sender) wait() []ackAt { s.wg.Wait(); return s.acks }

func maxGap(acks []ackAt, partitions map[int]bool, after time.Time) time.Duration {
	var times []time.Time
	for _, a := range acks {
		if partitions == nil || partitions[a.partition] {
			times = append(times, a.at)
		}
	}
	slices.SortFunc(times, func(a, b time.Time) int { return a.Compare(b) })
	var gap time.Duration
	for i := 1; i < len(times); i++ {
		if times[i].After(after) {
			gap = max(gap, times[i].Sub(times[i-1]))
		}
	}
	return gap
}

func ms(d time.Duration) float64 { return metrics.Ms(d) }

// ---------------------------------------------------------------- throughput

func (b *benv) throughput() {
	const records = 300_000
	raw := table{header: []string{"acks", "producers", "idempotent", "run", "records_s", "p50_ms", "p99_ms", "failed"}}
	type key struct {
		acks       string
		producers  int
		idempotent bool
	}
	groups := map[key][]float64{}
	var order []key
	for _, acks := range []int{-1, 1} {
		for _, producers := range []int{1, 4} {
			for _, idem := range []bool{true, false} {
				k := key{map[int]string{-1: "all", 1: "1"}[acks], producers, idem}
				order = append(order, k)
				for run := 1; run <= b.repeat; run++ {
					topic := fmt.Sprintf("tp-%s-%d-%v-%d", k.acks, producers, idem, run)
					_ = b.cl.Meta.CreateTopic(topic, 6, 3)
					_ = b.cl.WaitHealthy(topic, 3, 5*time.Second)
					var lat metrics.Samples
					var failed atomic.Int64
					var wg sync.WaitGroup
					start := time.Now()
					for p := range producers {
						wg.Add(1)
						go func() {
							defer wg.Done()
							pr := client.NewProducer(b.cl.Meta)
							pr.Acks, pr.Idempotent = acks, idem
							sem := make(chan struct{}, 5000)
							var inflight sync.WaitGroup
							for i := range records / producers {
								sem <- struct{}{}
								t0 := time.Now()
								ch := pr.Send(topic, fmt.Sprintf("k%d", (i*7+p)%1000), fmt.Sprintf("v%d", i))
								inflight.Add(1)
								go func() {
									defer inflight.Done()
									if (<-ch).Err != nil {
										failed.Add(1)
									}
									lat.Add(time.Since(t0))
									<-sem
								}()
							}
							inflight.Wait()
							pr.Close()
						}()
					}
					wg.Wait()
					el := time.Since(start)
					rate := float64(records) / el.Seconds()
					sum := lat.Summary()
					raw.add(k.acks, producers, idem, run, rate, sum.P50Ms, sum.P99Ms, failed.Load())
					groups[k] = append(groups[k], rate)
					fmt.Printf("  acks=%s producers=%d idempotent=%v run %d: %.0f records/s (p50 %.1f ms, p99 %.1f ms, %d failed)\n",
						k.acks, producers, idem, run, rate, sum.P50Ms, sum.P99Ms, failed.Load())
				}
			}
		}
	}
	raw.write(filepath.Join(b.out, "throughput.csv"))
	sum := table{header: []string{"acks", "producers", "idempotent", "records_s_mean", "records_s_std", "runs"}}
	for _, k := range order {
		sum.add(k.acks, k.producers, k.idempotent, mean(groups[k]), std(groups[k]), len(groups[k]))
	}
	sum.write(filepath.Join(b.out, "throughput_summary.csv"))
}

// ---------------------------------------------------------------- rebalance

const (
	// Producers outrun the group, so a backlog exists when production stops and its
	// drain rate is the capacity of the group after the change. A consumer handles
	// about 4000 records/s (250 µs each): each run produces 5000 records/s per
	// consumer of the larger group size.
	ratePerConsumer = 5000
	consumerDelay   = "250us"
	consumerCommit  = "50ms"
)

func (b *benv) describe(group string) *proto.Group {
	g, err := b.cl.Meta.Describe(group)
	if err != nil {
		return nil
	}
	return g
}

func (b *benv) waitMembers(group string, members int, balanced bool, after uint64, timeout time.Duration) (*proto.Group, time.Time) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if g := b.describe(group); g != nil && len(g.Members) == members && g.Generation > after {
			assigned, sizes := 0, []int{}
			for _, m := range g.Members {
				assigned += len(g.Assignment[m])
				sizes = append(sizes, len(g.Assignment[m]))
			}
			if assigned == 6 && (!balanced || slices.Max(sizes)-slices.Min(sizes) <= 1) {
				return g, time.Now()
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil, time.Time{}
}

func owners(g *proto.Group) map[int]string {
	out := map[int]string{}
	for m, ps := range g.Assignment {
		for _, p := range ps {
			out[p] = m
		}
	}
	return out
}

func (b *benv) totalLag(group string) int64 {
	lag, err := b.cl.Meta.Lag(group)
	if err != nil {
		return -1
	}
	var t int64
	for _, l := range lag {
		t += l.Lag
	}
	return t
}

type rebalanceResult struct {
	reassignMs, resumeMs, coordMs, drainRate float64
	duplicates, gaps                         int64
}

func (b *benv) rebalanceRun(failure string, n, run int) (rebalanceResult, bool) {
	res := rebalanceResult{drainRate: math.NaN()}
	tag := fmt.Sprintf("%s-%d-%d", failure, n, run)
	topic, group := "rb-"+tag, "g-"+tag
	_ = b.cl.Meta.CreateTopic(topic, 6, 3)
	_ = b.cl.WaitHealthy(topic, 3, 5*time.Second)

	var sinks []string
	names := []string{}
	start := func(name string) {
		sink, err := b.cl.StartConsumer(name, group, topic, "-process-delay", consumerDelay, "-commit-interval", consumerCommit)
		if err != nil {
			log.Fatal(err)
		}
		sinks = append(sinks, sink)
		names = append(names, name)
	}
	defer func() {
		for _, nm := range names {
			b.cl.Kill(nm)
		}
	}()
	for i := 1; i <= n; i++ {
		start(fmt.Sprintf("%s-c%d", tag, i)) // unique names: sink files are append-only
	}
	g0, _ := b.waitMembers(group, n, true, 0, 15*time.Second)
	if g0 == nil {
		fmt.Println("  group did not form; skipping run")
		return res, false
	}
	ctx, stop := context.WithCancel(context.Background())
	snd := startSender(ctx, b.cl.Meta, topic, "rb", ratePerConsumer*(n+1))
	time.Sleep(2500 * time.Millisecond)

	g0 = b.describe(group)
	own0, off0 := owners(g0), maps(g0.Offsets)
	victim := tag + "-c1"
	after, balanced := n-1, true
	t0 := time.Now()
	switch failure {
	case "join":
		start(fmt.Sprintf("%s-c%d", tag, n+1))
		after = n + 1
	case "leave":
		go b.cl.Stop(victim) // SIGTERM: the consumer commits and sends LeaveGroup
	case "crash":
		b.cl.Kill(victim)
	case "pause":
		b.cl.Pause(victim)
	}
	g1, reassigned := b.waitMembers(group, after, balanced, g0.Generation, 20*time.Second)
	if g1 == nil {
		fmt.Println("  no rebalance observed; skipping run")
		stop()
		snd.wait()
		return res, false
	}
	res.reassignMs = ms(reassigned.Sub(t0))
	own1 := owners(g1)
	var moved []int
	for p, m := range own1 {
		if own0[p] != m {
			moved = append(moved, p)
		}
	}
	// Resume: every partition that changed owner commits progress again.
	resumed := time.Time{}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		g := b.describe(group)
		if g == nil {
			continue
		}
		ok := true
		for _, p := range moved {
			ok = ok && g.Offsets[p] > off0[p]
		}
		if ok {
			resumed = time.Now()
			break
		}
	}
	if resumed.IsZero() {
		fmt.Println("  consumption did not resume; skipping run")
		stop()
		snd.wait()
		return res, false
	}
	res.resumeMs = ms(resumed.Sub(t0))
	if failure == "pause" {
		time.Sleep(time.Second)
		b.cl.Resume(victim) // the zombie wakes up, finds itself removed and rejoins
	}

	// Stop producing, then measure how fast the backlog drains.
	stop()
	acks := snd.wait()
	time.Sleep(200 * time.Millisecond)
	l0 := b.totalLag(group)
	drainStart := time.Now()
	for l := l0; l > 0 && time.Since(drainStart) < 60*time.Second; l = b.totalLag(group) {
		time.Sleep(20 * time.Millisecond)
	}
	if secs := time.Since(drainStart).Seconds(); l0 >= 1000 && secs > 0 {
		res.drainRate = float64(l0) / secs
	}
	time.Sleep(300 * time.Millisecond)
	for _, nm := range names {
		if nm == victim && failure == "pause" {
			b.cl.Resume(nm)
		}
		b.cl.Stop(nm)
	}
	names = nil

	// Gaps and duplicates against the final committed offsets.
	gF := b.describe(group)
	lag, _ := b.cl.Meta.Lag(group)
	hw, start0 := map[int]int64{}, map[int]int64{}
	for _, l := range lag {
		hw[l.Partition], start0[l.Partition] = l.HW, l.LogStart
	}
	if gF != nil {
		d, _ := verify.ReadSinks(sinks...)
		cr := verify.Consumption(d, gF.Offsets, hw, start0)
		res.duplicates, res.gaps = cr.Redelivered, cr.Skipped
	}
	_ = acks
	return res, true
}

func maps(m map[int]int64) map[int]int64 {
	out := make(map[int]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (b *benv) rebalance(counts []int, failures []string) {
	raw := table{header: []string{"failure", "consumers_before", "run", "reassign_ms", "resume_ms", "drain_rate_rps", "duplicates", "gaps"}}
	sum := table{header: []string{"failure", "consumers_before", "reassign_ms", "reassign_ms_std", "resume_ms", "resume_ms_std", "drain_rate_rps", "duplicates", "gaps", "runs"}}
	for _, failure := range failures {
		for _, n := range counts {
			var re, rs, dr, dup []float64
			var gaps int64
			runs := 0
			for run := 1; run <= b.repeat; run++ {
				r, ok := b.rebalanceRun(failure, n, run)
				if !ok {
					continue
				}
				runs++
				raw.add(failure, n, run, r.reassignMs, r.resumeMs, r.drainRate, r.duplicates, r.gaps)
				re, rs, dr, dup = append(re, r.reassignMs), append(rs, r.resumeMs), append(dr, r.drainRate), append(dup, float64(r.duplicates))
				gaps += r.gaps
				fmt.Printf("  %-5s %d consumers run %d: reassigned %.0f ms, consuming again %.0f ms, drain %.0f rec/s, %d duplicates, %d gaps\n",
					failure, n, run, r.reassignMs, r.resumeMs, r.drainRate, r.duplicates, r.gaps)
			}
			sum.add(failure, n, mean(re), std(re), mean(rs), std(rs), mean(dr), mean(dup), gaps, runs)
		}
	}
	raw.write(filepath.Join(b.out, "results.csv"))
	sum.write(filepath.Join(b.out, "summary.csv"))
}

// ---------------------------------------------------------------- failover

func (b *benv) failover() {
	raw := table{header: []string{"kind", "run", "detect_ms", "pause_ms", "lost", "duplicates"}}
	sum := table{header: []string{"kind", "detect_ms", "detect_ms_std", "pause_ms", "pause_ms_std", "lost", "duplicates", "runs"}}
	for _, kind := range []string{"partition-leader", "raft-leader"} {
		var detect, pause []float64
		var lost, dups int
		for run := 1; run <= max(b.repeat, 3); run++ {
			topic := fmt.Sprintf("fo-%s-%d", kind, run)
			_ = b.cl.Meta.CreateTopic(topic, 6, 3)
			_ = b.cl.WaitHealthy(topic, 3, 5*time.Second)
			ctx, stop := context.WithCancel(context.Background())
			var senders []*sender
			for i := range 3 {
				senders = append(senders, startSender(ctx, b.cl.Meta, topic, fmt.Sprintf("f%d", i), 3000))
			}
			time.Sleep(1500 * time.Millisecond)

			var det time.Duration
			var affected map[int]bool
			var killAt time.Time
			var restart func()
			if kind == "partition-leader" {
				md, _ := b.cl.Meta.Metadata(time.Second)
				victim, best := 0, -1
				counts := map[int]int{}
				for _, p := range md.Partitions {
					if p.TP.Topic == topic {
						counts[p.Leader]++
					}
				}
				for id, c := range counts {
					if c > best || (c == best && id < victim) {
						victim, best = id, c
					}
				}
				affected = map[int]bool{}
				for _, p := range md.Partitions {
					if p.TP.Topic == topic && p.Leader == victim {
						affected[p.TP.Partition] = true
					}
				}
				killAt = time.Now()
				b.cl.Kill(fmt.Sprintf("broker%d", victim))
				for time.Since(killAt) < 10*time.Second {
					if md2, err := b.cl.Meta.Metadata(time.Second); err == nil {
						moved := true
						for _, p := range md2.Partitions {
							if p.TP.Topic == topic && (p.Leader == victim || p.Leader < 0) {
								moved = false
							}
						}
						if moved {
							det = time.Since(killAt)
							break
						}
					}
					time.Sleep(10 * time.Millisecond)
				}
				restart = func() { _ = b.cl.StartBroker(victim) }
			} else {
				leader := b.cl.MetaLeader()
				killAt = time.Now()
				b.cl.Kill(fmt.Sprintf("meta%d", leader))
				for time.Since(killAt) < 5*time.Second {
					if l := b.cl.MetaLeader(); l != 0 && l != leader {
						det = time.Since(killAt)
						break
					}
					time.Sleep(2 * time.Millisecond)
				}
				restart = func() { _ = b.cl.StartMeta(leader) }
			}
			time.Sleep(2 * time.Second)
			restart()
			time.Sleep(1500 * time.Millisecond)
			stop()
			var acks []ackAt
			var errs int64
			for _, s := range senders {
				acks = append(acks, s.wait()...)
				errs += s.errs.Load()
			}
			_, _ = b.cl.WaitConverged(topic, 20*time.Second)
			logs, _ := b.cl.Meta.ReadAll(topic)
			va := make([]verify.Ack, len(acks))
			for i, a := range acks {
				va[i] = verify.Ack{Partition: a.partition, Offset: a.offset, Value: a.value}
			}
			rep := verify.Log(logs, va)
			pauseDur := maxGap(acks, affected, killAt.Add(-time.Second))
			raw.add(kind, run, ms(det), ms(pauseDur), rep.LostAcked+int(errs), rep.Duplicates)
			detect, pause = append(detect, ms(det)), append(pause, ms(pauseDur))
			lost += rep.LostAcked + int(errs)
			dups += rep.Duplicates
			fmt.Printf("  %s run %d: new leader after %.0f ms, longest produce pause %.0f ms, lost %d, duplicates %d\n",
				kind, run, ms(det), ms(pauseDur), rep.LostAcked+int(errs), rep.Duplicates)
		}
		sum.add(kind, mean(detect), std(detect), mean(pause), std(pause), lost, dups, len(detect))
	}
	raw.write(filepath.Join(b.out, "failover.csv"))
	sum.write(filepath.Join(b.out, "failover_summary.csv"))
}
