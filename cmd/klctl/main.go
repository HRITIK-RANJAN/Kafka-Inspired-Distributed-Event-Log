// Command klctl is an admin and test CLI.
//
//	klctl create orders 6 3            # topic, partitions, replication
//	klctl produce orders 10000         # keyed records, acks=all, idempotent
//	klctl metadata                     # leaders, epochs, ISRs
//	klctl group g                      # generation, strategy, assignment, committed offsets
//	klctl lag g                        # per-partition committed offset, HW and lag
//	klctl meta-status                  # Raft role/term of each ownership node
//	klctl status 127.0.0.1:7911        # replicas hosted by a broker: role, epoch, LEO, HW, segments
//	klctl metrics 127.0.0.1:7911       # counters and gauges (broker or ownership-service node)
//	klctl isolate|heal <addr>          # cut a process off from the network, or reconnect it
//	klctl delay <addr> <ms>            # slow every call of a process
//	klctl drop <addr> <percent>        # fail this percentage of a process's calls
//	klctl loseacks <addr> <percent>    # process this percentage of produces but swallow the acknowledgement
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"kafkalog/internal/client"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

func main() {
	metaAddrs := flag.String("meta", "127.0.0.1:7901,127.0.0.1:7902,127.0.0.1:7903", "ownership service nodes")
	flag.Parse()
	addrs := strings.Split(*metaAddrs, ",")
	m := client.NewMeta(addrs)
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	switch args[0] {
	case "create":
		need(args, 4)
		parts, _ := strconv.Atoi(args[2])
		rf, _ := strconv.Atoi(args[3])
		exitOn(m.CreateTopic(args[1], parts, rf))
		fmt.Println("created", args[1])
	case "produce":
		need(args, 3)
		n, _ := strconv.Atoi(args[2])
		p := client.NewProducer(m)
		start := time.Now()
		var results []<-chan client.Result
		for i := range n {
			results = append(results, p.Send(args[1], fmt.Sprintf("key-%d", i%100), fmt.Sprintf("value-%d", i)))
		}
		failed := 0
		for _, r := range results {
			if (<-r).Err != nil {
				failed++
			}
		}
		p.Close()
		el := time.Since(start)
		fmt.Printf("%d records in %v (%.0f/s), %d failed, %d retries, %d backpressure waits, %d duplicate batches suppressed\n",
			n, el.Round(time.Millisecond), float64(n)/el.Seconds(), failed, p.Retries(), p.BackpressureEvents(), p.DuplicatesSuppressed())
	case "metadata":
		md, err := m.Metadata(3 * time.Second)
		exitOn(err)
		fmt.Printf("version %d, brokers %v\n", md.Version, md.Brokers)
		for _, p := range md.Partitions {
			fmt.Printf("  %-12s leader=%2d epoch=%d replicas=%v isr=%v\n", p.TP, p.Leader, p.Epoch, p.Replicas, p.ISR)
		}
	case "group":
		need(args, 2)
		g, err := m.Describe(args[1])
		exitOn(err)
		fmt.Printf("topic %s strategy %s generation %d members %v\n  assignment %v\n  offsets %v\n", g.Topic, g.Assignor, g.Generation, g.Members, g.Assignment, g.Offsets)
	case "lag":
		need(args, 2)
		lag, err := m.Lag(args[1])
		exitOn(err)
		fmt.Printf("%-9s %-10s %-7s %12s %12s %12s %10s\n", "partition", "owner", "leader", "committed", "HW", "log start", "lag")
		var total int64
		for _, l := range lag {
			fmt.Printf("%-9d %-10s %-7d %12d %12d %12d %10d\n", l.Partition, l.Owner, l.Leader, l.Committed, l.HW, l.LogStart, l.Lag)
			total += l.Lag
		}
		fmt.Printf("total lag %d\n", total)
	case "meta-status":
		for _, a := range addrs {
			var st proto.MetaStatus
			if err := rpc.CallT(a, "/meta/status", time.Second, &proto.Empty{}, &st); err != nil {
				fmt.Printf("%s: %v\n", a, err)
				continue
			}
			fmt.Printf("%s: node %d %s term %d leader %d commit %d version %d\n", a, st.ID, st.Role, st.Term, st.LeaderID, st.Commit, st.Version)
		}
	case "status":
		need(args, 2)
		var st proto.BrokerStatus
		exitOn(rpc.CallT(args[1], "/status", 2*time.Second, &proto.BrokerStatusReq{}, &st))
		fmt.Printf("broker %d lease valid=%v\n", st.ID, st.LeaseValid)
		for _, r := range st.Replicas {
			fmt.Printf("  %-12s %-8s epoch=%d LEO=%d HW=%d start=%d segments=%d bytes=%d isr=%v\n",
				r.TP, r.Role, r.Epoch, r.LEO, r.HW, r.LogStart, r.Segments, r.Bytes, r.ISR)
		}
	case "metrics":
		need(args, 2)
		out, err := client.Metrics(args[1])
		exitOn(err)
		b, _ := json.MarshalIndent(out, "", "  ")
		fmt.Println(string(b))
	case "isolate":
		need(args, 2)
		exitOn(client.SetFaults(args[1], rpc.Faults{Isolated: true}))
		fmt.Println(args[1], "isolated")
	case "heal":
		need(args, 2)
		exitOn(client.SetFaults(args[1], rpc.Faults{}))
		fmt.Println(args[1], "healed")
	case "delay":
		need(args, 3)
		ms, _ := strconv.Atoi(args[2])
		exitOn(client.SetFaults(args[1], rpc.Faults{DelayMs: ms}))
		fmt.Printf("%s: every call delayed by %d ms\n", args[1], ms)
	case "drop":
		need(args, 3)
		pct, _ := strconv.Atoi(args[2])
		exitOn(client.SetFaults(args[1], rpc.Faults{DropPct: pct}))
		fmt.Printf("%s: %d%% of calls fail\n", args[1], pct)
	case "loseacks":
		need(args, 3)
		pct, _ := strconv.Atoi(args[2])
		exitOn(client.SetFaults(args[1], rpc.Faults{LoseAckPct: pct}))
		fmt.Printf("%s: %d%% of produce acknowledgements are lost\n", args[1], pct)
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: klctl [-meta addrs] <command>
  create <topic> <partitions> <replication>   produce <topic> <n>
  metadata | group <g> | lag <g> | meta-status
  status <broker addr> | metrics <addr>
  isolate <addr> | heal <addr> | delay <addr> <ms> | drop <addr> <percent> | loseacks <addr> <percent>`)
	os.Exit(2)
}

func need(args []string, n int) {
	if len(args) < n {
		usage()
	}
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
