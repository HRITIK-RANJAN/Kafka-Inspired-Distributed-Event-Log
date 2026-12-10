package raft

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"kafkalog/internal/rpc"
)

// member is one in-process Raft node with its own HTTP listener.
type member struct {
	id      int
	r       *Raft
	srv     *http.Server
	mu      sync.Mutex
	applied []string
}

type testCluster struct {
	t       *testing.T
	fsync   bool
	dirs    map[int]string
	peers   map[int]string
	members map[int]*member
}

func newTestCluster(t *testing.T, n int, fsync ...bool) *testCluster {
	tc := &testCluster{t: t, fsync: len(fsync) > 0 && fsync[0], dirs: map[int]string{}, peers: map[int]string{}, members: map[int]*member{}}
	for id := 1; id <= n; id++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		tc.peers[id] = ln.Addr().String()
		ln.Close()
		tc.dirs[id] = t.TempDir()
	}
	for id := 1; id <= n; id++ {
		tc.start(id)
	}
	t.Cleanup(func() {
		for id := range tc.members {
			tc.stop(id)
		}
	})
	return tc
}

func (tc *testCluster) start(id int) {
	ch := make(chan ApplyMsg, 128)
	r, err := New(Config{
		ID: id, Peers: tc.peers, DataDir: tc.dirs[id], Fsync: tc.fsync,
		ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
	}, ch)
	if err != nil {
		tc.t.Fatal(err)
	}
	m := &member{id: id, r: r}
	mux := http.NewServeMux()
	rpc.Handle(mux, "/raft/vote", func(_ context.Context, a *VoteArgs) (*VoteReply, error) { return r.HandleVote(a), nil })
	rpc.Handle(mux, "/raft/append", func(_ context.Context, a *AppendArgs) (*AppendReply, error) { return r.HandleAppend(a), nil })
	m.srv = &http.Server{Handler: mux}
	var ln net.Listener
	for range 50 { // the port may take a moment to free after a restart
		if ln, err = net.Listen("tcp", tc.peers[id]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		tc.t.Fatal(err)
	}
	go m.srv.Serve(ln)
	go func() {
		for msg := range ch {
			if msg.Data != nil {
				m.mu.Lock()
				m.applied = append(m.applied, string(msg.Data))
				m.mu.Unlock()
			}
		}
	}()
	tc.members[id] = m
}

func (tc *testCluster) stop(id int) {
	m := tc.members[id]
	m.srv.Close()
	m.r.Stop()
	delete(tc.members, id)
}

func (tc *testCluster) leader() int {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for id, m := range tc.members {
			if m.r.Status().Role == Leader {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	tc.t.Fatal("no leader elected")
	return 0
}

func (tc *testCluster) propose(s string) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, err := tc.members[tc.leader()].r.Propose([]byte(s)); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	tc.t.Fatalf("could not propose %q", s)
}

// waitApplied waits until every live member has applied want entries and
// checks that all of them applied the identical sequence.
func (tc *testCluster) waitApplied(want int) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		done := true
		for _, m := range tc.members {
			m.mu.Lock()
			n := len(m.applied)
			m.mu.Unlock()
			if n < want {
				done = false
			}
		}
		if done {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	var ref []string
	for _, m := range tc.members {
		m.mu.Lock()
		got := append([]string(nil), m.applied...)
		m.mu.Unlock()
		if len(got) < want {
			tc.t.Fatalf("member %d applied %d/%d", m.id, len(got), want)
		}
		if ref == nil {
			ref = got
			continue
		}
		for i := range want {
			if got[i] != ref[i] {
				tc.t.Fatalf("member %d diverged at %d: %q vs %q", m.id, i, got[i], ref[i])
			}
		}
	}
}

func TestElectionAndReplication(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.leader()
	for i := range 100 {
		tc.propose(fmt.Sprintf("cmd-%d", i))
	}
	tc.waitApplied(100)
}

func TestLeaderFailover(t *testing.T) {
	tc := newTestCluster(t, 3)
	for i := range 20 {
		tc.propose(fmt.Sprintf("a-%d", i))
	}
	tc.waitApplied(20)
	old := tc.leader()
	tc.stop(old)
	newLeader := tc.leader()
	if newLeader == old {
		t.Fatal("dead member still leader")
	}
	for i := range 20 {
		tc.propose(fmt.Sprintf("b-%d", i))
	}
	tc.waitApplied(40)
	// The old leader rejoins and catches up on everything it missed.
	tc.start(old)
	tc.waitApplied(40)
}

func TestRestartRecoversLog(t *testing.T) {
	tc := newTestCluster(t, 3)
	for i := range 30 {
		tc.propose(fmt.Sprintf("x-%d", i))
	}
	tc.waitApplied(30)
	for id := 1; id <= 3; id++ {
		tc.stop(id)
	}
	for id := 1; id <= 3; id++ {
		tc.start(id)
	}
	tc.leader()
	tc.propose("after-restart")
	tc.waitApplied(31) // all 30 old entries re-applied from disk, plus one new
}

func TestMinorityCannotCommit(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.propose("ok")
	tc.waitApplied(1)
	l := tc.leader()
	for id := range tc.members {
		if id != l {
			tc.stop(id)
		}
	}
	// The isolated leader may accept the proposal into its log, but must not
	// commit it, and CheckQuorum must make it step down.
	tc.members[l].r.Propose([]byte("lost"))
	time.Sleep(600 * time.Millisecond)
	st := tc.members[l].r.Status()
	if st.CommitIndex >= st.LastIndex && st.LastIndex > 2 {
		t.Fatalf("minority committed: %+v", st)
	}
	if st.Role == Leader {
		t.Fatal("leader without quorum did not step down")
	}
}

// TestGroupCommitWithFsync drives concurrent proposals through the leader's
// background-fsync path and checks every entry commits identically everywhere.
func TestGroupCommitWithFsync(t *testing.T) {
	tc := newTestCluster(t, 3, true)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 25 {
				tc.propose(fmt.Sprintf("w%d-%d", w, i))
			}
		}()
	}
	wg.Wait()
	tc.waitApplied(200)
}
