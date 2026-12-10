// Command demo runs the event-log experiments against real ownership-service,
// broker and consumer processes, and writes results/REPORT.md and
// results/results.json.
//
//	make build && ./bin/demo                       # everything
//	./bin/demo -only leader-failure,zombie         # selected scenarios
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"kafkalog/internal/cluster"
)

type env struct {
	cl       *cluster.Cluster
	bin      string
	work     string
	clusters *[]*cluster.Cluster
}

func main() {
	binDir := flag.String("bin", "bin", "directory with metad, broker, consumer binaries")
	out := flag.String("out", "results", "report directory")
	only := flag.String("only", "", "comma-separated scenarios (default all)")
	flag.Parse()

	abs, _ := filepath.Abs(*binDir)
	for _, b := range []string{"metad", "broker", "consumer"} {
		if _, err := os.Stat(filepath.Join(abs, b)); err != nil {
			log.Fatalf("%s missing — run `make build` first", b)
		}
	}
	work, err := os.MkdirTemp("", "kafkalog-demo-")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("data and logs under %s\n", work)

	var clusters []*cluster.Cluster
	cleanup := func() {
		for _, c := range clusters {
			c.StopAll()
		}
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	go func() { <-sig; cleanup(); os.Exit(1) }()
	defer cleanup()

	cl := cluster.New(abs, filepath.Join(work, "main"), 3, 7900)
	clusters = append(clusters, cl)
	if err := cl.StartAll(); err != nil {
		log.Fatal(err)
	}
	e := &env{cl: cl, bin: abs, work: work, clusters: &clusters}

	all := []struct {
		name string
		fn   func(*env) *Scenario
	}{
		{"basic", scBasic},
		{"leader-failure", scLeaderFailure},
		{"zombie", scZombie},
		{"idempotence", scIdempotence},
		{"consumer-groups", scConsumerGroups},
		{"assignors", scAssignors},
		{"backpressure", scBackpressure},
		{"retention", scRetention},
		{"network-partition", scNetworkPartition},
		{"meta-failover", scMetaFailover},
		{"bench", scBench},
	}
	want := map[string]bool{}
	for _, n := range strings.Split(*only, ",") {
		if n != "" {
			want[n] = true
		}
	}
	var results []*Scenario
	for _, sc := range all {
		if len(want) > 0 && !want[sc.name] {
			continue
		}
		start := time.Now()
		s := sc.fn(e)
		s.Seconds = time.Since(start).Seconds()
		results = append(results, s)
	}
	envInfo := map[string]string{
		"go": runtime.Version(), "os": runtime.GOOS + "/" + runtime.GOARCH, "cpus": fmt.Sprint(runtime.NumCPU()),
		"ownership service": "3-node Raft (fsync on)", "brokers": "3", "replication": "3", "min.insync": "2",
		"broker lease / timeout": "800ms / 1200ms", "consumer session": "1500ms", "broker fsync": "off (replication-based durability)",
		"producer": "idempotent (producer ids + sequence numbers)",
	}
	if err := writeReport(*out, results, envInfo); err != nil {
		log.Fatal(err)
	}
	failed := 0
	for _, s := range results {
		if !s.Pass {
			failed++
		}
	}
	fmt.Printf("\n%d/%d scenarios passed — report in %s/REPORT.md\n", len(results)-failed, len(results), *out)
	if failed > 0 {
		cleanup()
		os.Exit(1)
	}
}
