package client

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// PartitionLag is one partition of a consumer group: where the group is
// (Committed) against where the log is (HW = what consumers may read).
type PartitionLag struct {
	Partition int    `json:"partition"`
	Owner     string `json:"owner"`
	Leader    int    `json:"leader"`
	Committed int64  `json:"committed"`
	HW        int64  `json:"hw"`
	LEO       int64  `json:"leo"`
	LogStart  int64  `json:"logStart"`
	Lag       int64  `json:"lag"` // HW − Committed
}

// Lag reports, for every partition of the group's topic, the committed offset,
// the leader's high watermark and the resulting lag.
func (m *Meta) Lag(group string) ([]PartitionLag, error) {
	g, err := m.Describe(group)
	if err != nil {
		return nil, err
	}
	md, err := m.Metadata(3 * time.Second)
	if err != nil {
		return nil, err
	}
	owner := map[int]string{}
	for member, parts := range g.Assignment {
		for _, p := range parts {
			owner[p] = member
		}
	}
	var out []PartitionLag
	for _, pm := range md.Partitions {
		if pm.TP.Topic != g.Topic {
			continue
		}
		l := PartitionLag{Partition: pm.TP.Partition, Owner: owner[pm.TP.Partition], Leader: pm.Leader, Committed: g.Offsets[pm.TP.Partition]}
		if pm.Leader > 0 {
			var st proto.BrokerStatus
			if err := rpc.CallT(md.BrokerAddr(pm.Leader), "/status", 2*time.Second, &proto.BrokerStatusReq{}, &st); err == nil {
				for _, r := range st.Replicas {
					if r.TP == pm.TP {
						l.HW, l.LEO, l.LogStart = r.HW, r.LEO, r.LogStart
					}
				}
			}
		}
		l.Lag = max(0, l.HW-max(l.Committed, l.LogStart))
		out = append(out, l)
	}
	slices.SortFunc(out, func(a, b PartitionLag) int { return a.Partition - b.Partition })
	return out, nil
}

// ReadAll reads every partition of topic from its log start up to the high
// watermark, straight from the leaders. It is meant for verification.
func (m *Meta) ReadAll(topic string) (map[int][]proto.Record, error) {
	md, err := m.Metadata(3 * time.Second)
	if err != nil {
		return nil, err
	}
	out := map[int][]proto.Record{}
	for _, pm := range md.Partitions {
		if pm.TP.Topic != topic {
			continue
		}
		var recs []proto.Record
		for off := int64(0); ; {
			var resp proto.FetchResp
			if err := rpc.CallT(md.BrokerAddr(pm.Leader), "/fetch", 5*time.Second,
				&proto.FetchReq{TP: pm.TP, Offset: off, MaxRecords: 5000}, &resp); err != nil {
				return nil, fmt.Errorf("%s: %w", pm.TP, err)
			}
			recs = append(recs, resp.Records...)
			if len(resp.Records) == 0 {
				break
			}
			off = resp.Records[len(resp.Records)-1].Offset + 1
			if off >= resp.HW {
				break
			}
		}
		out[pm.TP.Partition] = recs
	}
	return out, nil
}

// SetFaults changes the fault injection of the process at addr (a broker or
// an ownership-service node).
func SetFaults(addr string, f rpc.Faults) error {
	return rpc.CallT(addr, "/admin/faults", 2*time.Second, &f, &rpc.Faults{})
}

// Metrics fetches GET /metrics of a broker or ownership-service node.
func Metrics(addr string) (map[string]any, error) {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://" + addr + "/metrics")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var out map[string]any
	return out, json.Unmarshal(data, &out)
}
