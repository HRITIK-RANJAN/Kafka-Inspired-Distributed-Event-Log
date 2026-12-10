// Command verifier checks a finished run against the brokers' logs.
//
//	verifier -topic orders -acked '/tmp/p*.acked.jsonl' [-group g -sinks '/tmp/c*.sink']
//
// It reads every partition of the topic straight from the leaders and checks:
//
//   - lostAcked: every record a producer was told was stored is in the log, at
//     the offset it was told (must be 0);
//   - duplicates, orderViolations: extra stored copies, and per-key order;
//   - with -group: skipped (committed records no consumer processed, must be
//     0 — nothing committed is ever skipped), redelivered (processed more than
//     once: at-least-once duplicates) and overcommit.
//
// It prints one JSON report and exits 1 if any hard check fails.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/verify"
)

func main() {
	metaAddrs := flag.String("meta", "127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903", "ownership service nodes")
	topic := flag.String("topic", "orders", "topic")
	acked := flag.String("acked", "", "producer ack files (glob), from `producer -out`")
	group := flag.String("group", "", "consumer group to check")
	sinks := flag.String("sinks", "", "consumer sink files (glob), from `consumer -sink`")
	allowDup := flag.Bool("allow-duplicates", false, "do not fail on duplicates (non-idempotent producers)")
	flag.Parse()

	m := client.NewMeta(strings.Split(*metaAddrs, ","))
	logs, err := m.ReadAll(*topic)
	exitOn(err)
	var acks []verify.Ack
	if *acked != "" {
		acks, err = verify.ReadAcks(*acked)
		exitOn(err)
	}
	lr := verify.Log(logs, acks)
	ok := lr.LostAcked == 0 && lr.WrongOffset == 0 && lr.OrderViolations == 0 && (*allowDup || lr.Duplicates == 0)
	report := map[string]any{"topic": *topic, "log": lr}

	if *group != "" {
		d, err := verify.ReadSinks(*sinks)
		exitOn(err)
		g, err := m.Describe(*group)
		exitOn(err)
		lag, err := m.Lag(*group)
		exitOn(err)
		hw, start := map[int]int64{}, map[int]int64{}
		for _, l := range lag {
			hw[l.Partition], start[l.Partition] = l.HW, l.LogStart
		}
		cr := verify.Consumption(d, g.Offsets, hw, start)
		report["consumption"] = cr
		report["groupLag"] = lag
		ok = ok && cr.Skipped == 0 && cr.Overcommit == 0
	}
	report["ok"] = ok
	report["checkedAt"] = time.Now().Format(time.RFC3339)
	b, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(b))
	if !ok {
		os.Exit(1)
	}
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "verifier:", err)
		os.Exit(2)
	}
}
