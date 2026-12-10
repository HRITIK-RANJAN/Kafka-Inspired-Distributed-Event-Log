package rpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type echoReq struct{ N int }
type echoResp struct{ N int }

func newServer(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	Handle(mux, "/echo", func(_ context.Context, r *echoReq) (*echoResp, error) { return &echoResp{N: r.N + 1}, nil })
	Handle(mux, "/fail", func(_ context.Context, _ *echoReq) (*echoResp, error) {
		return nil, &Error{Code: "NotLeader", Msg: "nope", Hint: "10.0.0.1:1", RetryMs: 42}
	})
	Handle(mux, "/produce", func(_ context.Context, r *echoReq) (*echoResp, error) { return &echoResp{N: r.N}, nil })
	RegisterAdmin(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	t.Cleanup(func() { SetFaults(Faults{}) })
	return strings.TrimPrefix(srv.URL, "http://")
}

func TestCallRoundTripAndApplicationErrors(t *testing.T) {
	addr := newServer(t)
	var out echoResp
	if err := CallT(addr, "/echo", time.Second, &echoReq{N: 41}, &out); err != nil || out.N != 42 {
		t.Fatalf("%v %+v", err, out)
	}
	err := CallT(addr, "/fail", time.Second, &echoReq{}, &out)
	e, ok := err.(*Error)
	if !ok || e.Code != "NotLeader" || e.Hint != "10.0.0.1:1" || e.RetryMs != 42 || Code(err) != "NotLeader" || IsNetErr(err) {
		t.Fatalf("%#v", err)
	}
	if err := CallT("127.0.0.1:1", "/echo", 200*time.Millisecond, &echoReq{}, &out); !IsNetErr(err) {
		t.Fatalf("a refused connection must be a network error, got %v", err)
	}
}

func TestIsolationBlocksBothDirectionsButNotAdmin(t *testing.T) {
	addr := newServer(t)
	var out echoResp
	// Outgoing calls of an isolated process fail at once.
	SetFaults(Faults{Isolated: true})
	if err := CallT(addr, "/echo", time.Second, &echoReq{}, &out); !IsNetErr(err) {
		t.Fatalf("outgoing call from an isolated process: %v", err)
	}
	SetFaults(Faults{})
	// Incoming: the server side drops the connection (plain net/http client, so
	// the client-side fault does not interfere).
	h := http.NewServeMux()
	Handle(h, "/echo", func(_ context.Context, r *echoReq) (*echoResp, error) { return &echoResp{}, nil })
	srv := httptest.NewServer(h)
	defer srv.Close()
	faults.Store(&Faults{Isolated: true})
	resp, err := http.Post(srv.URL+"/echo", "application/json", strings.NewReader("{}"))
	faults.Store(nil)
	if err == nil {
		resp.Body.Close()
		t.Fatal("an isolated server answered")
	}
	// The admin endpoint still works on an isolated process, so it can be healed.
	SetFaults(Faults{})
	resp, err = http.Post("http://"+addr+"/admin/faults", "application/json", strings.NewReader(`{"isolated":true}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !GetFaults().Isolated {
		t.Fatal("admin did not set the fault")
	}
}

func TestLostAcknowledgementStillProcessesTheRequest(t *testing.T) {
	var processed atomic.Int32
	mux := http.NewServeMux()
	Handle(mux, "/produce", func(_ context.Context, r *echoReq) (*echoResp, error) { processed.Add(1); return &echoResp{}, nil })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	SetFaults(Faults{LoseAckPct: 100})
	defer SetFaults(Faults{})
	// Plain net/http, so that only the server side is under test.
	resp, err := http.Post("http://"+addr+"/produce", "application/json", strings.NewReader("{}"))
	if err == nil {
		resp.Body.Close()
		t.Fatal("the acknowledgement arrived")
	}
	if n := processed.Load(); n != 1 {
		t.Fatalf("request processed %d times, want 1 (the work is done, only the answer is lost)", n)
	}
}

func TestDelayFaultSlowsCalls(t *testing.T) {
	addr := newServer(t)
	SetFaults(Faults{DelayMs: 120})
	var out echoResp
	start := time.Now()
	if err := CallT(addr, "/echo", 2*time.Second, &echoReq{}, &out); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 200*time.Millisecond { // outgoing + incoming delay
		t.Fatalf("call took %v, want at least 240ms of injected delay", d)
	}
}
