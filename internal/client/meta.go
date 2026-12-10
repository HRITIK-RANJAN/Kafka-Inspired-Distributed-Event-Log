// Package client contains the producer, the consumer-group member, and a
// small client for the ownership service that all of them (and brokers) use.
package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// Meta talks to the ownership service, following the Raft leader.
type Meta struct {
	addrs   []string
	mu      sync.Mutex
	leader  string
	next    int
	Timeout time.Duration // per attempt
}

func NewMeta(addrs []string) *Meta { return &Meta{addrs: addrs, Timeout: time.Second} }

// Call sends req to the current leader, following NotLeader hints and trying
// other nodes on network errors or while no leader is elected, until ctx ends.
func (m *Meta) Call(ctx context.Context, path string, req, resp any) error {
	backoff := 10 * time.Millisecond
	for {
		addr := m.target()
		actx, cancel := context.WithTimeout(ctx, m.Timeout)
		err := rpc.Call(actx, addr, path, req, resp)
		cancel()
		if err == nil {
			m.setLeader(addr)
			return nil
		}
		var e *rpc.Error
		switch {
		case errors.As(err, &e) && e.Code == proto.ErrNotLeader && e.Hint != "":
			m.setLeader(e.Hint)
			continue
		case rpc.IsNetErr(err), rpc.Code(err) == proto.ErrNoLeader, rpc.Code(err) == proto.ErrNotLeader:
			m.setLeader("")
		case rpc.Code(err) == proto.ErrTimeout:
		default:
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w (last: %v)", path, ctx.Err(), err)
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 100*time.Millisecond)
	}
}

// CallT is Call with an overall timeout.
func (m *Meta) CallT(path string, timeout time.Duration, req, resp any) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return m.Call(ctx, path, req, resp)
}

func (m *Meta) target() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.leader != "" {
		return m.leader
	}
	m.next = (m.next + 1) % len(m.addrs)
	return m.addrs[m.next]
}

func (m *Meta) setLeader(a string) {
	m.mu.Lock()
	m.leader = a
	m.mu.Unlock()
}

// Metadata fetches the current cluster metadata.
func (m *Meta) Metadata(timeout time.Duration) (*proto.Metadata, error) {
	var md proto.Metadata
	err := m.CallT("/meta/metadata", timeout, &proto.Empty{}, &md)
	return &md, err
}

// CreateTopic creates a topic.
func (m *Meta) CreateTopic(topic string, partitions, replication int) error {
	return m.CallT("/meta/create-topic", 5*time.Second,
		&proto.CreateTopicReq{Topic: topic, Partitions: partitions, Replication: replication}, &proto.Metadata{})
}

// Describe returns a consumer group's state.
func (m *Meta) Describe(group string) (*proto.Group, error) {
	var g proto.Group
	err := m.CallT("/group/describe", 3*time.Second, &proto.GroupReq{Group: group}, &g)
	return &g, err
}
