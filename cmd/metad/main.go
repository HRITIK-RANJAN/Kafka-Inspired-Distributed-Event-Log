// Command metad runs one node of the Raft-backed ownership service.
//
//	metad -id 1 -peers "1=127.0.0.1:7901,2=127.0.0.1:7902,3=127.0.0.1:7903" -data data/meta1
//	metad -config configs/metad-1.json            # file sets defaults, flags override
//
// It also serves GET /metrics (JSON counters and Raft/metadata gauges) and
// POST /admin/faults (fault injection).
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"kafkalog/internal/config"
	"kafkalog/internal/logging"
	"kafkalog/internal/meta"
)

func main() {
	cfg := config.DefaultMeta()
	if p := config.PathFromArgs(os.Args[1:]); p != "" {
		cfg.Peers = nil
		if err := config.Load(p, &cfg); err != nil {
			log.Fatal(err)
		}
	}
	flag.String("config", "", "JSON config file (flags override it)")
	flag.IntVar(&cfg.ID, "id", cfg.ID, "node id")
	peers := flag.String("peers", formatPeers(cfg.Peers), "all metadata nodes, id=addr,...")
	flag.StringVar(&cfg.Data, "data", cfg.Data, "data directory (default data/meta<id>)")
	flag.StringVar(&cfg.LogFormat, "log-format", cfg.LogFormat, "json or text")
	flag.BoolVar(&cfg.Fsync, "fsync", cfg.Fsync, "fsync the Raft log")
	flag.DurationVar((*time.Duration)(&cfg.BrokerTimeout), "broker-timeout", time.Duration(cfg.BrokerTimeout), "declare a broker failed after this silence (must exceed the broker lease)")
	flag.DurationVar((*time.Duration)(&cfg.SessionTimeout), "session-timeout", time.Duration(cfg.SessionTimeout), "declare a consumer failed after this silence")
	flag.Parse()

	pm := map[int]string{}
	for _, part := range strings.Split(*peers, ",") {
		k, v, _ := strings.Cut(part, "=")
		n, err := strconv.Atoi(k)
		if err != nil {
			log.Fatalf("bad peer %q", part)
		}
		pm[n] = v
	}
	if cfg.Data == "" {
		cfg.Data = fmt.Sprintf("data/meta%d", cfg.ID)
	}
	logger := logging.New("metad", cfg.ID, cfg.LogFormat, os.Stderr)
	s, err := meta.NewServer(meta.Config{ID: cfg.ID, Peers: pm, DataDir: cfg.Data, Fsync: cfg.Fsync,
		BrokerTimeout: time.Duration(cfg.BrokerTimeout), SessionTimeout: time.Duration(cfg.SessionTimeout), Logger: logger})
	if err != nil {
		log.Fatal(err)
	}
	logger.Info("listening on " + pm[cfg.ID])
	log.Fatal(http.ListenAndServe(pm[cfg.ID], s.Handler()))
}

func formatPeers(m map[string]string) string {
	var parts []string
	for k, v := range m {
		parts = append(parts, k+"="+v)
	}
	slices.Sort(parts)
	return strings.Join(parts, ",")
}
