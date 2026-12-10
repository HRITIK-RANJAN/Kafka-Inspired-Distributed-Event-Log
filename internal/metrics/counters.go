package metrics

import (
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
)

// Counters is a set of named, monotonically increasing counters.
type Counters struct {
	mu sync.RWMutex
	m  map[string]*atomic.Int64
}

func NewCounters() *Counters { return &Counters{m: map[string]*atomic.Int64{}} }

func (c *Counters) counter(name string) *atomic.Int64 {
	c.mu.RLock()
	v := c.m[name]
	c.mu.RUnlock()
	if v != nil {
		return v
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if v = c.m[name]; v == nil {
		v = new(atomic.Int64)
		c.m[name] = v
	}
	return v
}

func (c *Counters) Add(name string, n int64) { c.counter(name).Add(n) }
func (c *Counters) Inc(name string)          { c.counter(name).Add(1) }
func (c *Counters) Get(name string) int64    { return c.counter(name).Load() }

// Snapshot copies every counter.
func (c *Counters) Snapshot() map[string]int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]int64, len(c.m))
	for k, v := range c.m {
		out[k] = v.Load()
	}
	return out
}

// Handler serves {"counters": ..., "gauges": ...} as JSON. gauges, if not
// nil, is called on every request to report point-in-time values.
func Handler(c *Counters, gauges func() map[string]any) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		out := map[string]any{"counters": c.Snapshot()}
		if gauges != nil {
			out["gauges"] = gauges()
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(out)
	})
}
