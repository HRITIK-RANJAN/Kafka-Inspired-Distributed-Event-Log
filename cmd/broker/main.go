// Command broker runs one broker.
//
//	broker -id 1 -addr 127.0.0.1:7911 -meta 127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903
//	broker -config configs/broker-1.json          # file sets defaults, flags override
//
// Besides the produce/fetch API the broker serves GET /metrics (JSON counters
// and per-partition gauges) and POST /admin/faults (fault injection).
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"kafkalog/internal/broker"
	"kafkalog/internal/config"
	"kafkalog/internal/logging"
)

func main() {
	cfg := config.DefaultBroker()
	if p := config.PathFromArgs(os.Args[1:]); p != "" {
		if err := config.Load(p, &cfg); err != nil {
			log.Fatal(err)
		}
	}
	flag.String("config", "", "JSON config file (flags override it)")
	flag.IntVar(&cfg.ID, "id", cfg.ID, "broker id")
	flag.StringVar(&cfg.Addr, "addr", cfg.Addr, "listen address (default 127.0.0.1:791<id>)")
	flag.StringVar(&cfg.Advertise, "advertise", cfg.Advertise, "address other processes use to reach this broker (default: -addr)")
	metaAddrs := flag.String("meta", strings.Join(cfg.Meta, ","), "ownership service nodes")
	flag.StringVar(&cfg.Data, "data", cfg.Data, "data directory (default data/broker<id>)")
	flag.StringVar(&cfg.LogFormat, "log-format", cfg.LogFormat, "json or text")
	flag.BoolVar(&cfg.Fsync, "fsync", cfg.Fsync, "fsync appends (default: durability through replication, like Kafka)")
	flag.StringVar(&cfg.FsyncMode, "fsync-mode", cfg.FsyncMode, "group: batched flushes outside the lock; inline: baseline")
	flag.DurationVar((*time.Duration)(&cfg.Lease), "lease", time.Duration(cfg.Lease), "leadership lease after a successful heartbeat")
	flag.DurationVar((*time.Duration)(&cfg.LagMax), "lag-max", time.Duration(cfg.LagMax), "follower leaves the ISR after this long behind")
	flag.IntVar(&cfg.MinInsync, "min-insync", cfg.MinInsync, "minimum ISR size for acks=all")
	flag.Int64Var(&cfg.SegmentBytes, "segment-bytes", cfg.SegmentBytes, "roll a log segment at this size")
	flag.Int64Var(&cfg.RetentionBytes, "retention-bytes", cfg.RetentionBytes, "delete oldest segments beyond this log size (0 = keep all)")
	flag.DurationVar((*time.Duration)(&cfg.RetentionTime), "retention-time", time.Duration(cfg.RetentionTime), "delete segments not written for this long (0 = keep all)")
	flag.DurationVar((*time.Duration)(&cfg.Maintenance), "maintenance", time.Duration(cfg.Maintenance), "retention / HW checkpoint interval")
	flag.Int64Var(&cfg.MaxUncommitted, "max-uncommitted", cfg.MaxUncommitted, "per-partition bound on uncommitted records; beyond it produces get Backpressure")
	flag.Parse()
	if cfg.Addr == "" {
		cfg.Addr = fmt.Sprintf("127.0.0.1:%d", 7910+cfg.ID)
	}
	if cfg.Advertise == "" {
		cfg.Advertise = cfg.Addr
	}
	if cfg.Data == "" {
		cfg.Data = fmt.Sprintf("data/broker%d", cfg.ID)
	}
	logger := logging.New("broker", cfg.ID, cfg.LogFormat, os.Stderr)
	b, err := broker.New(broker.Config{ID: cfg.ID, Addr: cfg.Advertise, MetaAddrs: strings.Split(*metaAddrs, ","), DataDir: cfg.Data,
		Fsync: cfg.Fsync, FsyncInline: cfg.FsyncMode == "inline", Lease: time.Duration(cfg.Lease), LagMax: time.Duration(cfg.LagMax),
		MinISR: cfg.MinInsync, SegmentBytes: cfg.SegmentBytes, RetentionBytes: cfg.RetentionBytes,
		RetentionTime: time.Duration(cfg.RetentionTime), Maintenance: time.Duration(cfg.Maintenance),
		MaxUncommitted: cfg.MaxUncommitted, Logger: logger})
	if err != nil {
		log.Fatal(err)
	}
	b.Start()
	logger.Info("listening on " + cfg.Addr)
	log.Fatal(http.ListenAndServe(cfg.Addr, b.Handler()))
}
