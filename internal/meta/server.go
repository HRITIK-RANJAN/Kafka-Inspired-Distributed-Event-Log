package meta

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"kafkalog/internal/logging"
	"kafkalog/internal/metrics"
	"kafkalog/internal/proto"
	"kafkalog/internal/raft"
	"kafkalog/internal/rpc"
)

// Config configures one ownership-service node.
type Config struct {
	ID             int
	Peers          map[int]string // all metadata nodes: id -> address
	DataDir        string
	Fsync          bool
	BrokerTimeout  time.Duration // broker declared failed after this silence (> broker lease)
	SessionTimeout time.Duration // consumer declared failed after this silence
	Logger         *slog.Logger
}

// Server is one node of the ownership service. Only the Raft leader serves
// requests; followers answer NotLeader with the leader's address.
//
// Liveness (broker and consumer heartbeats) is soft state kept by the leader
// alone; only the decisions derived from it (elections, membership changes)
// go through Raft. A new leader starts every timer afresh, so it never
// mistakes its own recent election for a mass failure.
type Server struct {
	cfg      Config
	raft     *raft.Raft
	logf     func(string, ...any)
	counters *metrics.Counters

	mu      sync.Mutex
	fsm     *FSM
	applied uint64
	waiters map[uint64]*waiter

	liveMu      sync.Mutex
	leaderSince uint64 // term in which timers were last reset
	brokerSeen  map[int]time.Time
	memberSeen  map[string]time.Time // "group/member"
	stop        chan struct{}
}

type waiter struct {
	term uint64
	ch   chan error
}

func NewServer(cfg Config) (*Server, error) {
	s := &Server{
		cfg: cfg, fsm: NewFSM(), logf: logging.Printf(cfg.Logger), counters: metrics.NewCounters(),
		waiters:    map[uint64]*waiter{},
		brokerSeen: map[int]time.Time{}, memberSeen: map[string]time.Time{}, stop: make(chan struct{}),
	}
	applyCh := make(chan raft.ApplyMsg, 1024)
	r, err := raft.New(raft.Config{
		ID: cfg.ID, Peers: cfg.Peers, DataDir: cfg.DataDir, Fsync: cfg.Fsync,
		ElectionTimeout: 150 * time.Millisecond, HeartbeatInterval: 40 * time.Millisecond, Logger: cfg.Logger,
	}, applyCh)
	if err != nil {
		return nil, err
	}
	s.raft = r
	go s.applyLoop(applyCh)
	go s.monitor()
	return s, nil
}

func (s *Server) Stop() {
	close(s.stop)
	s.raft.Stop()
}

// ---------------------------------------------------------------- Raft plumbing

func (s *Server) applyLoop(ch <-chan raft.ApplyMsg) {
	for {
		var msg raft.ApplyMsg
		select {
		case <-s.stop:
			return
		case msg = <-ch:
		}
		var err error
		s.mu.Lock()
		if msg.Data != nil {
			var c Command
			if jerr := json.Unmarshal(msg.Data, &c); jerr != nil {
				panic(fmt.Sprintf("corrupt log entry %d: %v", msg.Index, jerr))
			}
			err = s.fsm.Apply(&c)
		}
		s.applied = msg.Index
		w := s.waiters[msg.Index]
		delete(s.waiters, msg.Index)
		s.mu.Unlock()
		if w != nil {
			if w.term != msg.Term {
				err = &rpc.Error{Code: proto.ErrNotLeader, Msg: "leadership changed before commit"}
			}
			w.ch <- err
		}
	}
}

// propose replicates c through Raft and returns the state machine's verdict.
func (s *Server) propose(c *Command) error {
	data, _ := json.Marshal(c)
	s.mu.Lock() // held across Propose so the waiter exists before apply
	idx, term, err := s.raft.Propose(data)
	if err != nil {
		s.mu.Unlock()
		return s.notLeader()
	}
	w := &waiter{term: term, ch: make(chan error, 1)}
	s.waiters[idx] = w
	s.mu.Unlock()
	select {
	case err := <-w.ch:
		return err
	case <-time.After(3 * time.Second):
		s.mu.Lock()
		delete(s.waiters, idx)
		s.mu.Unlock()
		return rpc.Errorf(proto.ErrTimeout, "raft index %d not committed", idx)
	}
}

// leaderRead checks that this node is the leader and has applied everything
// committed in its term, so the state it returns is current.
func (s *Server) leaderRead() error {
	st := s.raft.Status()
	if st.Role != raft.Leader {
		return s.notLeader()
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		ok := s.applied >= st.TermStart
		s.mu.Unlock()
		if ok {
			return nil
		}
		time.Sleep(2 * time.Millisecond)
	}
	return rpc.Errorf(proto.ErrTimeout, "leader not caught up")
}

func (s *Server) notLeader() error {
	st := s.raft.Status()
	if st.LeaderID != 0 && st.LeaderID != s.cfg.ID {
		return &rpc.Error{Code: proto.ErrNotLeader, Hint: s.cfg.Peers[st.LeaderID]}
	}
	return &rpc.Error{Code: proto.ErrNoLeader}
}

func (s *Server) snapshot() *proto.Metadata {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fsm.Metadata()
}

// ---------------------------------------------------------------- failure detection (leader only)

// resetTimersIfNewTerm gives every broker and member a fresh grace period the
// first time this node acts as leader in a term.
func (s *Server) resetTimersIfNewTerm(term uint64, md *proto.Metadata) {
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	if s.leaderSince == term {
		return
	}
	s.leaderSince = term
	now := time.Now()
	s.brokerSeen = map[int]time.Time{}
	for id := range md.Brokers {
		s.brokerSeen[id] = now
	}
	s.memberSeen = map[string]time.Time{}
	for g, grp := range md.Groups {
		for _, m := range grp.Members {
			s.memberSeen[g+"/"+m] = now
		}
	}
	s.logf("meta %d: leader for term %d; liveness timers reset", s.cfg.ID, term)
}

// monitor turns missed heartbeats into Raft decisions: re-elect partition
// leaders of failed brokers, bring offline partitions back, and remove
// failed consumers from their groups.
func (s *Server) monitor() {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		st := s.raft.Status()
		if st.Role != raft.Leader || s.leaderRead() != nil {
			continue
		}
		md := s.snapshot()
		s.resetTimersIfNewTerm(st.Term, md)

		s.liveMu.Lock()
		var dead []int
		for id := range md.Brokers {
			if time.Since(s.brokerSeen[id]) > s.cfg.BrokerTimeout {
				dead = append(dead, id)
			}
		}
		var gone []Command
		for g, grp := range md.Groups {
			for _, m := range grp.Members {
				if time.Since(s.memberSeen[g+"/"+m]) > s.cfg.SessionTimeout {
					gone = append(gone, Command{Op: OpLeave, Group: g, Member: m})
				}
			}
		}
		s.liveMu.Unlock()
		slices.Sort(dead)

		for _, p := range md.Partitions {
			needs := (p.Leader != -1 && slices.Contains(dead, p.Leader)) ||
				(p.Leader == -1 && slices.ContainsFunc(p.ISR, func(r int) bool { return !slices.Contains(dead, r) }))
			if !needs {
				continue
			}
			err := s.propose(&Command{Op: OpElect, TP: p.TP, Epoch: p.Epoch, Dead: dead})
			if err == nil {
				s.counters.Inc("leader_elections")
				np := s.snapshot().Partition(p.TP)
				s.logf("meta %d: %s leader %d → %d (epoch %d, isr %v, dead %v)", s.cfg.ID, p.TP, p.Leader, np.Leader, np.Epoch, np.ISR, dead)
			}
		}
		for _, c := range gone {
			if s.propose(&c) == nil {
				s.counters.Inc("session_expirations")
				s.logf("meta %d: member %s left group %s (session timeout)", s.cfg.ID, c.Member, c.Group)
			}
		}
	}
}

// ---------------------------------------------------------------- HTTP API

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	rpc.Handle(mux, "/raft/vote", func(_ context.Context, a *raft.VoteArgs) (*raft.VoteReply, error) {
		return s.raft.HandleVote(a), nil
	})
	rpc.Handle(mux, "/raft/append", func(_ context.Context, a *raft.AppendArgs) (*raft.AppendReply, error) {
		return s.raft.HandleAppend(a), nil
	})
	rpc.Handle(mux, "/meta/status", s.handleStatus)
	rpc.Handle(mux, "/meta/metadata", s.handleMetadata)
	rpc.Handle(mux, "/meta/create-topic", s.handleCreateTopic)
	rpc.Handle(mux, "/broker/heartbeat", s.handleBrokerHeartbeat)
	rpc.Handle(mux, "/broker/alter-isr", s.handleAlterISR)
	rpc.Handle(mux, "/group/join", s.handleJoin)
	rpc.Handle(mux, "/group/heartbeat", s.handleGroupHeartbeat)
	rpc.Handle(mux, "/group/leave", s.handleLeave)
	rpc.Handle(mux, "/group/commit", s.handleCommit)
	rpc.Handle(mux, "/group/describe", s.handleDescribe)
	rpc.RegisterAdmin(mux)
	mux.Handle("/metrics", metrics.Handler(s.counters, s.gauges))
	return mux
}

// gauges reports the state of this node for /metrics.
func (s *Server) gauges() map[string]any {
	st := s.raft.Status()
	s.mu.Lock()
	defer s.mu.Unlock()
	md := s.fsm.Metadata()
	offline := 0
	for _, p := range md.Partitions {
		if p.Leader < 0 {
			offline++
		}
	}
	return map[string]any{
		"nodeId": s.cfg.ID, "raftRole": st.Role.String(), "raftTerm": st.Term, "raftCommitIndex": st.CommitIndex,
		"metadataVersion": md.Version, "brokers": len(md.Brokers), "topics": len(md.Topics),
		"partitions": len(md.Partitions), "offlinePartitions": offline, "groups": len(md.Groups),
		"rebalances": s.fsm.Rebalances,
	}
}

func (s *Server) handleStatus(_ context.Context, _ *proto.Empty) (*proto.MetaStatus, error) {
	st := s.raft.Status()
	s.mu.Lock()
	v := s.fsm.Version()
	s.mu.Unlock()
	return &proto.MetaStatus{ID: s.cfg.ID, Role: st.Role.String(), Term: st.Term, LeaderID: st.LeaderID, Commit: st.CommitIndex, Version: v}, nil
}

func (s *Server) handleMetadata(_ context.Context, _ *proto.Empty) (*proto.Metadata, error) {
	if err := s.leaderRead(); err != nil {
		return nil, err
	}
	return s.snapshot(), nil
}

func (s *Server) handleCreateTopic(_ context.Context, r *proto.CreateTopicReq) (*proto.Metadata, error) {
	if err := s.propose(&Command{Op: OpCreateTopic, Topic: r.Topic, Partitions: r.Partitions, Replication: r.Replication}); err != nil {
		return nil, err
	}
	return s.snapshot(), nil
}

// handleBrokerHeartbeat records liveness, registers new incarnations through
// Raft, and returns metadata when the broker's copy is out of date. A broker
// may lead partitions only while its heartbeats succeed (its lease).
func (s *Server) handleBrokerHeartbeat(_ context.Context, r *proto.BrokerHeartbeatReq) (*proto.BrokerHeartbeatResp, error) {
	if err := s.leaderRead(); err != nil {
		return nil, err
	}
	md := s.snapshot()
	if b, ok := md.Brokers[r.ID]; !ok || b.Incarnation != r.Incarnation || b.Addr != r.Addr {
		if err := s.propose(&Command{Op: OpRegisterBroker, Broker: r.ID, Addr: r.Addr, Incarnation: r.Incarnation}); err != nil {
			return nil, err
		}
		s.logf("meta %d: broker %d registered (incarnation %d)", s.cfg.ID, r.ID, r.Incarnation)
		md = s.snapshot()
	}
	s.liveMu.Lock()
	s.brokerSeen[r.ID] = time.Now()
	s.liveMu.Unlock()
	if md.Version == r.Version {
		return &proto.BrokerHeartbeatResp{}, nil
	}
	return &proto.BrokerHeartbeatResp{Metadata: md}, nil
}

func (s *Server) handleAlterISR(_ context.Context, r *proto.AlterISRReq) (*proto.Partition, error) {
	if err := s.propose(&Command{Op: OpAlterISR, TP: r.TP, Leader: r.Leader, Epoch: r.Epoch, ISR: r.ISR}); err != nil {
		return nil, err
	}
	return s.snapshot().Partition(r.TP), nil
}

func (s *Server) memberState(group, member string) (*proto.MemberState, error) {
	md := s.snapshot()
	g := md.Groups[group]
	if g == nil || !slices.Contains(g.Members, member) {
		return nil, &rpc.Error{Code: "UnknownMember", Msg: member}
	}
	ms := &proto.MemberState{Generation: g.Generation, Partitions: g.Assignment[member], Offsets: map[int]int64{}}
	for _, p := range ms.Partitions {
		ms.Offsets[p] = g.Offsets[p] // 0 if never committed: start from the beginning
	}
	return ms, nil
}

func (s *Server) touchMember(group, member string) {
	s.liveMu.Lock()
	s.memberSeen[group+"/"+member] = time.Now()
	s.liveMu.Unlock()
}

func (s *Server) handleJoin(_ context.Context, r *proto.JoinReq) (*proto.MemberState, error) {
	s.touchMember(r.Group, r.Member)
	if err := s.propose(&Command{Op: OpJoin, Group: r.Group, Topic: r.Topic, Member: r.Member, Assignor: r.Assignor}); err != nil {
		return nil, err
	}
	return s.memberState(r.Group, r.Member)
}

func (s *Server) handleGroupHeartbeat(_ context.Context, r *proto.GroupHeartbeatReq) (*proto.MemberState, error) {
	if err := s.leaderRead(); err != nil {
		return nil, err
	}
	ms, err := s.memberState(r.Group, r.Member)
	if err == nil {
		s.touchMember(r.Group, r.Member)
	}
	return ms, err
}

func (s *Server) handleLeave(_ context.Context, r *proto.LeaveReq) (*proto.Empty, error) {
	return &proto.Empty{}, s.propose(&Command{Op: OpLeave, Group: r.Group, Member: r.Member})
}

func (s *Server) handleCommit(_ context.Context, r *proto.CommitReq) (*proto.Empty, error) {
	if err := s.propose(&Command{Op: OpCommit, Group: r.Group, Member: r.Member, Generation: r.Generation, Offsets: r.Offsets}); err != nil {
		if c := rpc.Code(err); c == proto.ErrIllegalGeneration || c == proto.ErrNotAssigned {
			s.counters.Inc("fenced_commits") // a stale owner was refused
		}
		return nil, err
	}
	s.counters.Inc("commits")
	s.touchMember(r.Group, r.Member)
	return &proto.Empty{}, nil
}

func (s *Server) handleDescribe(_ context.Context, r *proto.GroupReq) (*proto.Group, error) {
	if err := s.leaderRead(); err != nil {
		return nil, err
	}
	g := s.snapshot().Groups[r.Group]
	if g == nil {
		return nil, &rpc.Error{Code: "UnknownGroup", Msg: r.Group}
	}
	return g, nil
}
