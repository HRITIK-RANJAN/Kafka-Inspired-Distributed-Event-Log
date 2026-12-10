// Command consumer is a consumer-group worker. It appends every record it
// processes to a sink file ("partition offset key value" per line), flushes
// the sink before each offset commit, and can crash on purpose.
//
//	consumer -group g -topic orders -id c1 -sink c1.sink [-crash-after 5000]
//	         [-process-delay 200us] [-max-unacked 5000] [-assignor sticky]
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/proto"
)

func main() {
	metaAddrs := flag.String("meta", "127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903", "ownership service nodes")
	group := flag.String("group", "g", "consumer group")
	topic := flag.String("topic", "orders", "topic")
	id := flag.String("id", fmt.Sprintf("c%d", os.Getpid()), "member id")
	sinkPath := flag.String("sink", "", "output file (default <id>.sink)")
	crashAfter := flag.Int("crash-after", 0, "exit abruptly after processing this many records, without committing")
	delay := flag.Duration("process-delay", 0, "simulated work per record (a slow consumer)")
	maxUnacked := flag.Int("max-unacked", 0, "per-partition cap on delivered-but-uncommitted records (0 = unlimited)")
	assignorName := flag.String("assignor", "range", "range, roundrobin or sticky (used when this member creates the group)")
	commitEvery := flag.Duration("commit-interval", 200*time.Millisecond, "how often offsets are committed")
	flag.Parse()
	if *sinkPath == "" {
		*sinkPath = *id + ".sink"
	}
	f, err := os.OpenFile(*sinkPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	logger := log.New(os.Stderr, fmt.Sprintf("[%s] ", *id), log.Lmicroseconds)
	var mu sync.Mutex
	w := bufio.NewWriterSize(f, 1<<16)
	processed := 0
	var debt time.Duration // simulated work not yet slept off (sleeping per record is too coarse)

	c := client.NewConsumer(client.NewMeta(strings.Split(*metaAddrs, ",")), *group, *topic, *id)
	c.Handle = func(p int, r proto.Record) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, "%d %d %s %s\n", p, r.Offset, r.Key, r.Value)
		processed++
		if *delay > 0 {
			if debt += *delay; debt >= time.Millisecond {
				time.Sleep(debt)
				debt = 0
			}
		}
		if *crashAfter > 0 && processed >= *crashAfter {
			w.Flush() // processed and recorded, but the offsets are never committed
			logger.Printf("crashing after %d records", processed)
			os.Exit(3)
		}
	}
	c.MaxUnacked, c.Assignor, c.CommitInterval = *maxUnacked, *assignorName, *commitEvery
	c.Flush = func() error {
		mu.Lock()
		defer mu.Unlock()
		return w.Flush()
	}
	c.OnAssign = func(gen uint64, parts []int) { logger.Printf("generation %d: partitions %v", gen, parts) }

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() { <-sig; cancel() }()
	if err := c.Run(ctx); err != nil {
		log.Fatal(err)
	}
	c.Flush()
	logger.Printf("stopped after %d records; max delivered-but-uncommitted on one partition: %d", processed, c.MaxObservedUnacked())
}
