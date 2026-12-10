package main

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/cluster"
	"kafkalog/internal/metrics"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
	"kafkalog/internal/verify"
)

// ack is one acknowledged record.
type ack struct {
	Value  string
	TP     proto.TP
	Offset int64
	At     time.Time
}

// load runs producers that send keyed records whose values encode
// "<producer>:<key>:<seq>", so per-key order can be checked afterwards.
type load struct {
	NoIdempotence bool // set before run: producers without ids and sequence numbers
	Acks          int  // set before run: 1 = leader only (default: -1, all in-sync replicas)

	mu           sync.Mutex
	acks         []ack
	errs         []string
	lat          metrics.Samples
	retries      int64
	backpressure int64
	suppressed   int64
	wg           sync.WaitGroup
}

// run sends up to n records (n <= 0: until ctx ends) with at most inflight
// outstanding.
func (l *load) run(ctx context.Context, meta *client.Meta, topic, name string, keys, n, inflight int) {
	l.runRate(ctx, meta, topic, name, keys, n, inflight, 0)
}

// runRate is run with at most perSec records per second (0 = unlimited).
func (l *load) runRate(ctx context.Context, meta *client.Meta, topic, name string, keys, n, inflight, perSec int) {
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		p := client.NewProducer(meta)
		p.Idempotent = !l.NoIdempotence
		if l.Acks != 0 {
			p.Acks = l.Acks
		}
		sem := make(chan struct{}, inflight)
		var wg sync.WaitGroup
		seq := map[string]int{}
		start := time.Now()
		for i := 0; (n <= 0 || i < n) && ctx.Err() == nil; i++ {
			if perSec > 0 {
				if ahead := time.Duration(i)*time.Second/time.Duration(perSec) - time.Since(start); ahead > 0 {
					time.Sleep(ahead)
				}
			}
			key := fmt.Sprintf("k%d", i%keys)
			seq[key]++
			value := fmt.Sprintf("%s:%s:%d", name, key, seq[key])
			sem <- struct{}{}
			start := time.Now()
			ch := p.Send(topic, key, value)
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := <-ch
				<-sem
				l.mu.Lock()
				defer l.mu.Unlock()
				if r.Err != nil {
					l.errs = append(l.errs, r.Err.Error())
					return
				}
				l.acks = append(l.acks, ack{Value: value, TP: r.TP, Offset: r.Offset, At: time.Now()})
				l.lat.Add(time.Since(start))
			}()
		}
		wg.Wait()
		p.Close()
		l.mu.Lock()
		l.retries += p.Retries()
		l.backpressure += p.BackpressureEvents()
		l.suppressed += p.DuplicatesSuppressed()
		l.mu.Unlock()
	}()
}

func (l *load) wait() { l.wg.Wait() }

func (l *load) snapshot() ([]ack, []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.acks), slices.Clone(l.errs)
}

// readTopic reads every partition of topic below its HW from the leaders.
func readTopic(cl *cluster.Cluster, topic string) (map[int][]proto.Record, error) {
	return cl.Meta.ReadAll(topic)
}

// facts compares the logs with the acknowledgements.
type facts struct {
	records, missing, duplicates, orderViolations, wrongOffset int
}

func analyse(logs map[int][]proto.Record, acks []ack) facts {
	va := make([]verify.Ack, len(acks))
	for i, a := range acks {
		va[i] = verify.Ack{Partition: a.TP.Partition, Offset: a.Offset, Value: a.Value}
	}
	r := verify.Log(logs, va)
	return facts{records: r.Records, missing: r.LostAcked, duplicates: r.Duplicates, orderViolations: r.OrderViolations, wrongOffset: r.WrongOffset}
}

// maxGapAfter returns the longest pause in acknowledgements for partition p
// (all partitions if p < 0) that starts after t.
func maxGapAfter(acks []ack, topic string, p int, t time.Time) time.Duration {
	var times []time.Time
	for _, a := range acks {
		if a.TP.Topic == topic && (p < 0 || a.TP.Partition == p) {
			times = append(times, a.At)
		}
	}
	slices.SortFunc(times, func(a, b time.Time) int { return a.Compare(b) })
	var gap time.Duration
	for i := 1; i < len(times); i++ {
		if times[i].After(t) {
			gap = max(gap, times[i].Sub(times[i-1]))
		}
	}
	return gap
}

// readSinks parses consumer sink files into partition -> offset -> count.
func readSinks(paths ...string) (map[int]map[int64]int, error) {
	d, err := verify.ReadSinks(paths...)
	return d, err
}

// leaderCounts returns broker -> number of partitions of topic it leads.
func leaderCounts(md *proto.Metadata, topic string) map[int]int {
	out := map[int]int{}
	for _, p := range md.Partitions {
		if p.TP.Topic == topic {
			out[p.Leader]++
		}
	}
	return out
}

// busiestLeader is the broker leading the most partitions of topic.
func busiestLeader(md *proto.Metadata, topic string) int {
	best, n := 0, -1
	for b, c := range leaderCounts(md, topic) {
		if c > n || (c == n && b < best) {
			best, n = b, c
		}
	}
	return best
}

// activeLeaderSampler polls every broker and records, per partition, the
// largest number of brokers that simultaneously claimed to be a *serving*
// leader (role leader with a valid lease), plus how often a broker claimed
// leadership with an expired lease (and therefore refused requests).
type activeLeaderSampler struct {
	stop          chan struct{}
	done          chan struct{}
	maxActive     int
	refusedClaims int
	samples       int
}

func sampleLeaders(cl *cluster.Cluster, topic string) *activeLeaderSampler {
	s := &activeLeaderSampler{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		for {
			select {
			case <-s.stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			active := map[int]int{}
			for id := range cl.BrokerAddrs {
				var st proto.BrokerStatus
				if rpc.CallT(cl.BrokerAddrs[id], "/status", 100*time.Millisecond, &proto.BrokerStatusReq{}, &st) != nil {
					continue
				}
				for _, r := range st.Replicas {
					if r.TP.Topic != topic || r.Role != "leader" {
						continue
					}
					if st.LeaseValid {
						active[r.TP.Partition]++
					} else {
						s.refusedClaims++
					}
				}
			}
			s.samples++
			for _, n := range active {
				s.maxActive = max(s.maxActive, n)
			}
		}
	}()
	return s
}

func (s *activeLeaderSampler) finish() { close(s.stop); <-s.done }

func fmtMs(d time.Duration) string { return fmt.Sprintf("%.0f ms", metrics.Ms(d)) }

func rate(n int, d time.Duration) string { return fmt.Sprintf("%.0f/s", float64(n)/d.Seconds()) }
