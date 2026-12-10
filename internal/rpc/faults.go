package rpc

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"sync/atomic"
	"time"
)

// Faults is software fault injection for one process, set at run time through
// the /admin/faults endpoint (klctl isolate | heal | delay | drop).
//
//   - Isolated: the process behaves as if cut off from the network. Outgoing
//     calls fail at once and incoming connections are closed without an answer
//     (admin and metrics endpoints stay reachable).
//   - DelayMs: every outgoing and incoming call is slowed down.
//   - DropPct: this percentage of calls fails as a network error.
//   - LoseAckPct: this percentage of /produce requests is processed normally
//     but the acknowledgement never arrives (the connection is closed instead
//     of answering), the classic way a producer ends up resending a batch that
//     is already stored.
type Faults struct {
	Isolated   bool `json:"isolated"`
	DelayMs    int  `json:"delayMs"`
	DropPct    int  `json:"dropPct"`
	LoseAckPct int  `json:"loseAckPct"`
}

// loseAck reports whether the response to this request should be swallowed.
func loseAck(path string) bool {
	f := faults.Load()
	return f != nil && f.LoseAckPct > 0 && path == "/produce" && rand.IntN(100) < f.LoseAckPct
}

// dropConn closes the client's connection without answering.
func dropConn(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			conn.Close()
			return
		}
	}
	http.Error(w, "injected network fault", http.StatusServiceUnavailable)
}

var faults atomic.Pointer[Faults]

var errInjected = errors.New("injected network fault")

func SetFaults(f Faults) { faults.Store(&f) }
func GetFaults() Faults {
	if f := faults.Load(); f != nil {
		return *f
	}
	return Faults{}
}

// outgoing applies faults to a call this process is about to make.
func outgoing(ctx context.Context) error {
	f := faults.Load()
	if f == nil {
		return nil
	}
	if f.Isolated || (f.DropPct > 0 && rand.IntN(100) < f.DropPct) {
		return &NetError{errInjected}
	}
	return sleepCtx(ctx, time.Duration(f.DelayMs)*time.Millisecond)
}

// incoming applies faults to a request this process received. It reports
// false if the request was dropped (the connection is closed).
func incoming(w http.ResponseWriter, r *http.Request) bool {
	f := faults.Load()
	if f == nil {
		return true
	}
	if f.Isolated || (f.DropPct > 0 && rand.IntN(100) < f.DropPct) {
		dropConn(w)
		return false
	}
	_ = sleepCtx(r.Context(), time.Duration(f.DelayMs)*time.Millisecond)
	return true
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return &NetError{ctx.Err()}
	}
}

// RegisterAdmin adds /admin/faults. It is exempt from fault injection, so an
// isolated process can always be healed.
func RegisterAdmin(mux *http.ServeMux) {
	handle(mux, "/admin/faults", func(_ context.Context, f *Faults) (*Faults, error) {
		SetFaults(*f)
		return f, nil
	}, false)
}
