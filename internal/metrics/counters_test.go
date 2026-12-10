package metrics

import (
	"encoding/json"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestCountersAreConcurrencySafe(t *testing.T) {
	c := NewCounters()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				c.Inc("a")
				c.Add("b", 2)
			}
		}()
	}
	wg.Wait()
	if c.Get("a") != 8000 || c.Get("b") != 16000 || c.Get("never") != 0 {
		t.Fatalf("%v", c.Snapshot())
	}
}

func TestHandlerServesCountersAndGauges(t *testing.T) {
	c := NewCounters()
	c.Add("produce_records", 7)
	rec := httptest.NewRecorder()
	Handler(c, func() map[string]any { return map[string]any{"leaseValid": true} }).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	var out struct {
		Counters map[string]int64 `json:"counters"`
		Gauges   map[string]any   `json:"gauges"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Counters["produce_records"] != 7 || out.Gauges["leaseValid"] != true {
		t.Fatalf("%v %s", err, rec.Body.String())
	}
}

func TestSamplesSummary(t *testing.T) {
	var s Samples
	for i := 1; i <= 100; i++ {
		s.Add(time.Duration(i) * time.Millisecond)
	}
	sum := s.Summary()
	if sum.Count != 100 || sum.P50Ms < 49 || sum.P50Ms > 52 || sum.P99Ms < 98 || sum.MaxMs != 100 {
		t.Fatalf("%+v", sum)
	}
}
