// Package verify checks what producers were told and what consumers did
// against what the brokers actually store. It backs cmd/verifier, cmd/bench
// and the demo's experiments.
//
// Producers record every acknowledged record as an Ack; consumer workers
// write a sink line "partition offset key value" for every record processed.
// Values are "<producer>:<key>:<seq>" so per-key order can be checked.
package verify

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"kafkalog/internal/proto"
)

// Ack is one acknowledged record, as written by cmd/producer (one JSON line each).
type Ack struct {
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

// LogReport compares the logs with the acknowledgements.
type LogReport struct {
	Records         int `json:"records"`         // records in the logs
	Acked           int `json:"acked"`           // acknowledgements checked
	LostAcked       int `json:"lostAcked"`       // acknowledged but not in the log
	WrongOffset     int `json:"wrongOffset"`     // in the log, but not where it was acknowledged
	Duplicates      int `json:"duplicates"`      // extra copies of a value in the logs
	OrderViolations int `json:"orderViolations"` // a key's records out of producer order (first copies only)
}

// Log checks the logs (partition → records) against acks.
func Log(logs map[int][]proto.Record, acks []Ack) LogReport {
	type loc struct {
		partition int
		offset    int64
	}
	rep := LogReport{Acked: len(acks)}
	where := map[string][]loc{}
	for p, recs := range logs {
		last := map[string]int{}
		seen := map[string]bool{}
		for _, r := range recs {
			rep.Records++
			where[r.Value] = append(where[r.Value], loc{p, r.Offset})
			if seen[r.Value] {
				continue
			}
			seen[r.Value] = true
			i := strings.LastIndexByte(r.Value, ':')
			if i < 0 {
				continue
			}
			seq, _ := strconv.Atoi(r.Value[i+1:])
			if seq <= last[r.Value[:i]] {
				rep.OrderViolations++
			}
			last[r.Value[:i]] = seq
		}
	}
	for _, locs := range where {
		rep.Duplicates += len(locs) - 1
	}
	for _, a := range acks {
		locs := where[a.Value]
		switch {
		case len(locs) == 0:
			rep.LostAcked++
		case !slices.Contains(locs, loc{a.Partition, a.Offset}):
			rep.WrongOffset++
		}
	}
	return rep
}

// Delivery counts, per partition and offset, how often a consumer processed it.
type Delivery map[int]map[int64]int

// ConsumeReport checks consumption against the committed offsets.
type ConsumeReport struct {
	Committed   int64 `json:"committed"`   // records the group has committed (sum over partitions)
	Skipped     int64 `json:"skipped"`     // committed records no consumer ever processed (must be 0)
	Redelivered int64 `json:"redelivered"` // extra deliveries: processed more than once
	Processed   int64 `json:"processed"`   // deliveries in total
	Overcommit  int   `json:"overcommit"`  // partitions committed beyond the high watermark
}

// Consumption verifies at-least-once delivery: every record between a
// partition's log start and its committed offset was processed at least once,
// and no offset was committed beyond the high watermark.
func Consumption(d Delivery, committed, hw, logStart map[int]int64) ConsumeReport {
	var rep ConsumeReport
	for p, c := range committed {
		if c > hw[p] {
			rep.Overcommit++
		}
		for off := logStart[p]; off < c; off++ {
			rep.Committed++
			if d[p][off] == 0 {
				rep.Skipped++
			}
		}
	}
	for _, offs := range d {
		for _, n := range offs {
			rep.Processed += int64(n)
			rep.Redelivered += int64(n - 1)
		}
	}
	return rep
}

// ReadAcks reads the JSONL ack files matching glob patterns.
func ReadAcks(patterns ...string) ([]Ack, error) {
	var out []Ack
	for _, path := range expand(patterns) {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var a Ack
			if err := json.Unmarshal(sc.Bytes(), &a); err != nil {
				f.Close()
				return nil, fmt.Errorf("%s: %w", path, err)
			}
			out = append(out, a)
		}
		f.Close()
		if err := sc.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ReadSinks parses consumer sink files matching glob patterns. A missing file
// is not an error (a member may have been killed before writing).
func ReadSinks(patterns ...string) (Delivery, error) {
	out := Delivery{}
	for _, path := range expand(patterns) {
		f, err := os.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			fields := strings.Fields(sc.Text())
			if len(fields) < 2 {
				continue
			}
			p, _ := strconv.Atoi(fields[0])
			off, _ := strconv.ParseInt(fields[1], 10, 64)
			if out[p] == nil {
				out[p] = map[int64]int{}
			}
			out[p][off]++
		}
		f.Close()
	}
	return out, nil
}

func expand(patterns []string) []string {
	var out []string
	for _, pat := range patterns {
		if m, err := filepath.Glob(pat); err == nil && len(m) > 0 {
			out = append(out, m...)
		} else {
			out = append(out, pat)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}
