// Command producer is a load generator. It sends keyed records and writes
// every acknowledged record to a JSONL file for cmd/verifier.
//
//	producer -topic orders -count 100000 -out /tmp/p1.acked.jsonl
//	producer -topic orders -count 0 -rate 5000 -duration 30s     # steady load
//
// Values are "<name>:<key>:<seq>", so the verifier can check per-key order.
// A summary is printed as one JSON line when the run ends.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/metrics"
	"kafkalog/internal/verify"
)

func main() {
	metaAddrs := flag.String("meta", "127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903", "ownership service nodes")
	topic := flag.String("topic", "orders", "topic")
	name := flag.String("name", fmt.Sprintf("p%d", os.Getpid()), "producer name (part of every value)")
	count := flag.Int("count", 100000, "records to send (0 = until -duration or SIGTERM)")
	duration := flag.Duration("duration", 0, "stop after this long (0 = no limit)")
	rate := flag.Int("rate", 0, "records per second (0 = as fast as possible)")
	keys := flag.Int("keys", 100, "number of distinct keys")
	acks := flag.Int("acks", -1, "-1 = all in-sync replicas, 1 = leader only")
	idempotent := flag.Bool("idempotent", true, "producer ids and sequence numbers (no duplicates on retry)")
	batch := flag.Int("batch", 500, "maximum records per batch")
	inflight := flag.Int("inflight", 4000, "maximum unacknowledged records")
	out := flag.String("out", "", "write acknowledged records here (JSONL, for the verifier)")
	flag.Parse()

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() { <-sig; cancel() }()
	if *duration > 0 {
		time.AfterFunc(*duration, cancel)
	}

	var ackw *bufio.Writer
	var enc *json.Encoder
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		ackw = bufio.NewWriterSize(f, 1<<20)
		enc = json.NewEncoder(ackw)
		defer ackw.Flush()
	}

	p := client.NewProducer(client.NewMeta(strings.Split(*metaAddrs, ",")))
	p.Acks, p.Idempotent, p.MaxBatch = *acks, *idempotent, *batch
	sem := make(chan struct{}, *inflight)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var sent, acked, failed atomic.Int64
	var lat metrics.Samples
	seq := map[string]int{}
	start := time.Now()
	for i := 0; ctx.Err() == nil && (*count <= 0 || i < *count); i++ {
		if *rate > 0 {
			if ahead := time.Duration(i)*time.Second/time.Duration(*rate) - time.Since(start); ahead > 0 {
				time.Sleep(ahead)
			}
		}
		key := fmt.Sprintf("k%d", i%*keys)
		seq[key]++
		value := fmt.Sprintf("%s:%s:%d", *name, key, seq[key])
		sem <- struct{}{}
		t0 := time.Now()
		ch := p.Send(*topic, key, value)
		sent.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := <-ch
			<-sem
			if r.Err != nil {
				failed.Add(1)
				return
			}
			acked.Add(1)
			lat.Add(time.Since(t0))
			if enc != nil {
				mu.Lock()
				_ = enc.Encode(verify.Ack{Partition: r.TP.Partition, Offset: r.Offset, Key: key, Value: value})
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	p.Close()
	el := time.Since(start)
	sum := lat.Summary()
	b, _ := json.Marshal(map[string]any{
		"name": *name, "sent": sent.Load(), "acked": acked.Load(), "failed": failed.Load(),
		"seconds": el.Seconds(), "records_per_sec": float64(acked.Load()) / el.Seconds(),
		"p50_ms": sum.P50Ms, "p99_ms": sum.P99Ms, "retries": p.Retries(),
		"backpressure_events": p.BackpressureEvents(), "duplicates_suppressed": p.DuplicatesSuppressed(),
		"idempotent": *idempotent, "acks": *acks,
	})
	fmt.Println(string(b))
	if failed.Load() > 0 {
		os.Exit(1)
	}
}
