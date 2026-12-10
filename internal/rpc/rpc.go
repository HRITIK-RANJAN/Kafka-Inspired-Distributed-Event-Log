// Package rpc is a tiny JSON-over-HTTP RPC layer shared by servers and clients.
//
// Every call is a POST with a JSON body. Application errors travel as
// {"code": "...", "msg": "...", "hint": "..."} with a non-200 status so the
// caller can distinguish "the server said no" from "the network failed".
package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

// Error is an application-level error returned by a remote handler.
type Error struct {
	Code string `json:"code"`
	Msg  string `json:"msg,omitempty"`
	Hint string `json:"hint,omitempty"` // e.g. the current leader's address
	// RetryMs, on a Backpressure error, is how long the caller should wait
	// before sending again.
	RetryMs int `json:"retryMs,omitempty"`
}

func (e *Error) Error() string {
	if e.Msg != "" {
		return e.Code + ": " + e.Msg
	}
	return e.Code
}

// Errorf builds an *Error with a formatted message.
func Errorf(code, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// NetError wraps transport failures (connection refused, timeout, reset).
type NetError struct{ Err error }

func (e *NetError) Error() string { return "network: " + e.Err.Error() }
func (e *NetError) Unwrap() error { return e.Err }

// Code returns the application error code of err, or "" if it is not an *Error.
func Code(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// IsNetErr reports whether err is a transport failure.
func IsNetErr(err error) bool {
	var e *NetError
	return errors.As(err, &e)
}

var client = &http.Client{Transport: &http.Transport{
	MaxIdleConns:        512,
	MaxIdleConnsPerHost: 128,
	IdleConnTimeout:     30 * time.Second,
	DialContext:         (&net.Dialer{Timeout: 300 * time.Millisecond}).DialContext,
}}

// Call POSTs req as JSON to http://addr+path and decodes the reply into resp.
func Call(ctx context.Context, addr, path string, req, resp any) error {
	if err := outgoing(ctx); err != nil {
		return err
	}
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hres, err := client.Do(hreq)
	if err != nil {
		return &NetError{err}
	}
	defer hres.Body.Close()
	data, err := io.ReadAll(hres.Body)
	if err != nil {
		return &NetError{err}
	}
	if hres.StatusCode != http.StatusOK {
		var e Error
		if json.Unmarshal(data, &e) == nil && e.Code != "" {
			return &e
		}
		return &Error{Code: "HTTP", Msg: fmt.Sprintf("status %d: %s", hres.StatusCode, bytes.TrimSpace(data))}
	}
	if resp == nil {
		return nil
	}
	return json.Unmarshal(data, resp)
}

// CallT is Call with a timeout.
func CallT(addr, path string, timeout time.Duration, req, resp any) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return Call(ctx, addr, path, req, resp)
}

// Handle registers a typed JSON handler on mux.
func Handle[Req, Resp any](mux *http.ServeMux, path string, fn func(context.Context, *Req) (*Resp, error)) {
	handle(mux, path, fn, true)
}

func handle[Req, Resp any](mux *http.ServeMux, path string, fn func(context.Context, *Req) (*Resp, error), faulty bool) {
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if faulty && !incoming(w, r) {
			return
		}
		var req Req
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && err != io.EOF {
			writeErr(w, &Error{Code: "BadRequest", Msg: err.Error()})
			return
		}
		resp, err := fn(r.Context(), &req)
		if faulty && loseAck(path) {
			dropConn(w) // the work is done; only the answer is lost
			return
		}
		if err != nil {
			writeErr(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
}

func writeErr(w http.ResponseWriter, err error) {
	var e *Error
	status := http.StatusConflict
	if !errors.As(err, &e) {
		e = &Error{Code: "Internal", Msg: err.Error()}
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}
