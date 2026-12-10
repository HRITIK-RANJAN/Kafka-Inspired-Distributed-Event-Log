// Package metrics collects latency samples and summarises them as percentiles.
package metrics

import (
	"fmt"
	"slices"
	"sync"
	"time"
)

// Samples is a concurrency-safe bag of durations.
type Samples struct {
	mu sync.Mutex
	d  []time.Duration
}

func (s *Samples) Add(d time.Duration) {
	s.mu.Lock()
	s.d = append(s.d, d)
	s.mu.Unlock()
}

// AddAll appends every sample of o.
func (s *Samples) AddAll(o *Samples) {
	o.mu.Lock()
	d := slices.Clone(o.d)
	o.mu.Unlock()
	s.mu.Lock()
	s.d = append(s.d, d...)
	s.mu.Unlock()
}

// Summary is a percentile summary in milliseconds.
type Summary struct {
	Count  int     `json:"count"`
	MeanMs float64 `json:"meanMs"`
	P50Ms  float64 `json:"p50Ms"`
	P95Ms  float64 `json:"p95Ms"`
	P99Ms  float64 `json:"p99Ms"`
	MaxMs  float64 `json:"maxMs"`
}

func (s *Samples) Summary() Summary {
	s.mu.Lock()
	d := slices.Clone(s.d)
	s.mu.Unlock()
	if len(d) == 0 {
		return Summary{}
	}
	slices.Sort(d)
	var total time.Duration
	for _, x := range d {
		total += x
	}
	pct := func(p float64) float64 { return ms(d[min(len(d)-1, int(p*float64(len(d))))]) }
	return Summary{
		Count:  len(d),
		MeanMs: ms(total / time.Duration(len(d))),
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		MaxMs:  ms(d[len(d)-1]),
	}
}

func (s Summary) String() string {
	return fmt.Sprintf("n=%d mean=%.2fms p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms",
		s.Count, s.MeanMs, s.P50Ms, s.P95Ms, s.P99Ms, s.MaxMs)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// Ms converts a duration to fractional milliseconds.
func Ms(d time.Duration) float64 { return ms(d) }
