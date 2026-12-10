// Package raft implements the Raft consensus algorithm (leader election, log
// replication, persistence) as described in Ongaro & Ousterhout, plus two
// liveness refinements from the Raft thesis:
//
//   - CheckQuorum: a leader that has not heard from a majority within an
//     election timeout steps down, so a partitioned leader stops serving.
//   - Leader stickiness: a follower that heard from a live leader recently
//     ignores RequestVote, so a rejoining node cannot disrupt a healthy cluster.
//
// The package is transport-agnostic at the API level: the embedding server
// routes POST /raft/vote and /raft/append to HandleVote / HandleAppend.
package raft

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"kafkalog/internal/logging"
	"kafkalog/internal/rpc"
)

const maxBatch = 256 // max entries per AppendEntries RPC

// Config configures one Raft member.
type Config struct {
	ID                int            // this member's id (>= 1)
	Peers             map[int]string // every member (including self): id -> address
	DataDir           string
	Fsync             bool
	ElectionTimeout   time.Duration // randomised in [T, 2T)
	HeartbeatInterval time.Duration
	Logger            *slog.Logger
}

// Entry is one log record. Data == nil marks a leader no-op.
type Entry struct {
	Index uint64 `json:"i"`
	Term  uint64 `json:"t"`
	Data  []byte `json:"d,omitempty"`
}

// ApplyMsg is delivered, in log order, for every committed entry.
type ApplyMsg struct {
	Index, Term uint64
	Data        []byte
}

// NotLeaderError is returned by Propose on a non-leader.
type NotLeaderError struct{ LeaderID int }

func (e *NotLeaderError) Error() string { return fmt.Sprintf("not leader (leader=%d)", e.LeaderID) }

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Status is a point-in-time view used by the server and monitoring.
type Status struct {
	Role        Role
	Term        uint64
	LeaderID    int
	CommitIndex uint64
	LastIndex   uint64
	LastApplied uint64
	// TermStart is the index of the current leader's first entry. Once the
	// state machine has applied it, it reflects every previously committed write.
	TermStart uint64
}

// RPC messages.
type VoteArgs struct {
	Term         uint64 `json:"term"`
	CandidateID  int    `json:"candidate"`
	LastLogIndex uint64 `json:"lastIndex"`
	LastLogTerm  uint64 `json:"lastTerm"`
}

type VoteReply struct {
	Term    uint64 `json:"term"`
	Granted bool   `json:"granted"`
}

type AppendArgs struct {
	Term         uint64  `json:"term"`
	LeaderID     int     `json:"leader"`
	PrevLogIndex uint64  `json:"prevIndex"`
	PrevLogTerm  uint64  `json:"prevTerm"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"commit"`
}

type AppendReply struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictIndex uint64 `json:"conflictIndex,omitempty"` // where the leader should retry from
}

// Raft is one consensus member.
type Raft struct {
	mu    sync.Mutex
	cfg   Config
	store *storage
	logf  func(string, ...any)

	// persistent state
	term     uint64
	votedFor int
	log      []Entry // log[0] is a sentinel; log[i].Index == i

	// volatile state
	role              Role
	leaderID          int
	commitIndex       uint64
	lastApplied       uint64
	electionDeadline  time.Time
	lastLeaderContact time.Time

	// leader state
	termStart  uint64 // index of this leader's first (no-op) entry
	nextIndex  map[int]uint64
	matchIndex map[int]uint64
	lastAck    map[int]time.Time
	kick       map[int]chan struct{}
	// durableIndex is the last entry the leader has fsynced itself. Entries are
	// streamed to followers before that (Raft thesis §10.2.1); the leader just
	// doesn't count its own vote for an index until it is durable.
	durableIndex uint64
	persistKick  chan struct{}

	applyCh   chan<- ApplyMsg
	applyCond *sync.Cond
	stopCh    chan struct{}
	stopped   bool
}

// New restores state from cfg.DataDir and starts the member.
func New(cfg Config, applyCh chan<- ApplyMsg) (*Raft, error) {
	st, hs, entries, err := openStorage(cfg.DataDir, cfg.Fsync)
	if err != nil {
		return nil, err
	}
	r := &Raft{
		cfg:         cfg,
		store:       st,
		term:        hs.Term,
		votedFor:    hs.VotedFor,
		log:         append([]Entry{{}}, entries...),
		applyCh:     applyCh,
		stopCh:      make(chan struct{}),
		persistKick: make(chan struct{}, 1),
		logf:        logging.Printf(cfg.Logger),
	}
	r.applyCond = sync.NewCond(&r.mu)
	r.resetElectionTimer()
	r.logf("raft %d: restored term=%d votedFor=%d entries=%d", cfg.ID, r.term, r.votedFor, len(entries))
	go r.ticker()
	go r.applier()
	go r.persister()
	return r, nil
}

// Stop halts all goroutines and closes the log file.
func (r *Raft) Stop() {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.stopped = true
	r.role = Follower
	close(r.stopCh)
	r.applyCond.Broadcast()
	r.mu.Unlock()
	r.store.close()
}

// Propose appends data to the log if this member is the leader. It returns the
// index and term the entry will commit at; the caller learns the outcome when
// an ApplyMsg with that index arrives (same term = committed as proposed).
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.role != Leader {
		return 0, 0, &NotLeaderError{LeaderID: r.leaderID}
	}
	e := r.appendLocked(data)
	return e.Index, e.Term, nil
}

// Status returns a snapshot of this member's state.
func (r *Raft) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Status{
		Role:        r.role,
		Term:        r.term,
		LeaderID:    r.leaderID,
		CommitIndex: r.commitIndex,
		LastIndex:   r.lastIndex(),
		LastApplied: r.lastApplied,
		TermStart:   r.termStart,
	}
}

// ---------------------------------------------------------------- election

func (r *Raft) ticker() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-t.C:
		}
		r.mu.Lock()
		switch {
		case r.role == Leader:
			r.checkQuorumLocked()
		case time.Now().After(r.electionDeadline):
			r.startElectionLocked()
		}
		r.mu.Unlock()
	}
}

func (r *Raft) resetElectionTimer() {
	t := r.cfg.ElectionTimeout
	r.electionDeadline = time.Now().Add(t + rand.N(t))
}

func (r *Raft) startElectionLocked() {
	r.role = Candidate
	r.term++
	r.votedFor = r.cfg.ID
	r.leaderID = 0
	r.persistHardStateLocked()
	r.resetElectionTimer()
	term := r.term
	args := VoteArgs{Term: term, CandidateID: r.cfg.ID, LastLogIndex: r.lastIndex(), LastLogTerm: r.lastTerm()}
	r.logf("raft %d: election for term %d", r.cfg.ID, term)

	votes := 1
	if votes > len(r.cfg.Peers)/2 {
		r.becomeLeaderLocked()
		return
	}
	for id, addr := range r.cfg.Peers {
		if id == r.cfg.ID {
			continue
		}
		go func() {
			var reply VoteReply
			if err := rpc.CallT(addr, "/raft/vote", r.cfg.ElectionTimeout, &args, &reply); err != nil {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if reply.Term > r.term {
				r.stepDownLocked(reply.Term)
				return
			}
			if r.role != Candidate || r.term != term || !reply.Granted {
				return
			}
			votes++
			if votes > len(r.cfg.Peers)/2 {
				r.becomeLeaderLocked()
			}
		}()
	}
}

// HandleVote is the RequestVote RPC handler.
func (r *Raft) HandleVote(a *VoteArgs) *VoteReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Leader stickiness: while we believe a leader is alive, ignore candidates.
	if a.Term > r.term && r.leaderAliveLocked() {
		return &VoteReply{Term: r.term}
	}
	if a.Term > r.term {
		r.stepDownLocked(a.Term)
	}
	reply := &VoteReply{Term: r.term}
	if a.Term < r.term {
		return reply
	}
	upToDate := a.LastLogTerm > r.lastTerm() ||
		(a.LastLogTerm == r.lastTerm() && a.LastLogIndex >= r.lastIndex())
	if (r.votedFor == 0 || r.votedFor == a.CandidateID) && upToDate {
		r.votedFor = a.CandidateID
		r.persistHardStateLocked()
		r.resetElectionTimer()
		reply.Granted = true
	}
	return reply
}

func (r *Raft) leaderAliveLocked() bool {
	if r.role == Leader {
		return true
	}
	return r.leaderID != 0 && time.Since(r.lastLeaderContact) < r.cfg.ElectionTimeout
}

func (r *Raft) stepDownLocked(term uint64) {
	if term > r.term {
		r.term = term
		r.votedFor = 0
		r.persistHardStateLocked()
	}
	if r.role != Follower {
		r.logf("raft %d: stepping down in term %d", r.cfg.ID, r.term)
	}
	r.role = Follower
	if r.leaderID == r.cfg.ID {
		r.leaderID = 0
	}
}

func (r *Raft) becomeLeaderLocked() {
	r.role = Leader
	r.leaderID = r.cfg.ID
	r.nextIndex = map[int]uint64{}
	r.matchIndex = map[int]uint64{}
	r.lastAck = map[int]time.Time{}
	r.kick = map[int]chan struct{}{}
	now := time.Now()
	for id, addr := range r.cfg.Peers {
		if id == r.cfg.ID {
			continue
		}
		r.nextIndex[id] = r.lastIndex() + 1
		r.lastAck[id] = now
		r.kick[id] = make(chan struct{}, 1)
		go r.replicator(id, addr, r.term, r.kick[id])
	}
	// Everything appended as a follower was fsynced before it was acknowledged.
	r.durableIndex = r.lastIndex()
	// A no-op of the new term lets the leader commit entries of earlier terms.
	r.termStart = r.appendLocked(nil).Index
	r.logf("raft %d: became leader for term %d (last index %d)", r.cfg.ID, r.term, r.lastIndex())
}

// checkQuorumLocked makes a leader step down if a majority has gone quiet.
func (r *Raft) checkQuorumLocked() {
	alive := 1
	for id, t := range r.lastAck {
		if id != r.cfg.ID && time.Since(t) < r.cfg.ElectionTimeout {
			alive++
		}
	}
	if alive <= len(r.cfg.Peers)/2 {
		r.logf("raft %d: lost quorum, stepping down", r.cfg.ID)
		r.stepDownLocked(r.term)
		r.leaderID = 0
		r.resetElectionTimer()
	}
}

// ---------------------------------------------------------------- replication

// appendLocked adds an entry to the leader's log. The write reaches the OS
// immediately but the fsync happens in persister, outside the lock, so many
// concurrent proposals share one disk flush (group commit).
func (r *Raft) appendLocked(data []byte) Entry {
	e := Entry{Index: r.lastIndex() + 1, Term: r.term, Data: data}
	r.log = append(r.log, e)
	if err := r.store.write([]Entry{e}); err != nil {
		panic(fmt.Sprintf("raft: persisting log: %v", err)) // cannot continue safely
	}
	if r.cfg.Fsync {
		select {
		case r.persistKick <- struct{}{}:
		default:
		}
	} else {
		r.durableIndex = e.Index
	}
	r.kickAllLocked()
	r.advanceCommitLocked()
	return e
}

func (r *Raft) kickAllLocked() {
	for _, ch := range r.kick {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// persister fsyncs the leader's log in the background. One fsync makes every
// entry written before it durable, however many proposals arrived meanwhile.
func (r *Raft) persister() {
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.persistKick:
		}
		r.mu.Lock()
		if r.role != Leader || r.durableIndex >= r.lastIndex() {
			r.mu.Unlock()
			continue
		}
		target, f, gen := r.lastIndex(), r.store.f, r.store.gen
		r.mu.Unlock()

		err := f.Sync()

		r.mu.Lock()
		if r.store.gen == gen && r.role == Leader { // file not replaced meanwhile
			if err != nil {
				panic(fmt.Sprintf("raft: fsync: %v", err))
			}
			if target > r.durableIndex {
				r.durableIndex = target
				r.advanceCommitLocked()
			}
		}
		r.mu.Unlock()
	}
}

// replicator streams the log to one follower for the duration of one term.
func (r *Raft) replicator(peer int, addr string, term uint64, kick chan struct{}) {
	hb := time.NewTicker(r.cfg.HeartbeatInterval)
	defer hb.Stop()
	for {
		r.mu.Lock()
		if r.role != Leader || r.term != term || r.stopped {
			r.mu.Unlock()
			return
		}
		next := r.nextIndex[peer]
		prev := next - 1
		last := min(r.lastIndex(), prev+maxBatch)
		args := AppendArgs{
			Term:         term,
			LeaderID:     r.cfg.ID,
			PrevLogIndex: prev,
			PrevLogTerm:  r.log[prev].Term,
			Entries:      append([]Entry(nil), r.log[next:last+1]...),
			LeaderCommit: r.commitIndex,
		}
		r.mu.Unlock()

		var reply AppendReply
		err := rpc.CallT(addr, "/raft/append", r.cfg.ElectionTimeout, &args, &reply)

		r.mu.Lock()
		if r.role != Leader || r.term != term {
			r.mu.Unlock()
			return
		}
		more := false
		if err == nil {
			if reply.Term > r.term {
				r.stepDownLocked(reply.Term)
				r.mu.Unlock()
				return
			}
			r.lastAck[peer] = time.Now()
			if reply.Success {
				if m := prev + uint64(len(args.Entries)); m > r.matchIndex[peer] {
					r.matchIndex[peer] = m
				}
				r.nextIndex[peer] = max(r.nextIndex[peer], r.matchIndex[peer]+1)
				r.advanceCommitLocked()
				more = r.nextIndex[peer] <= r.lastIndex()
			} else {
				r.nextIndex[peer] = max(1, min(reply.ConflictIndex, r.lastIndex()+1))
				more = true
			}
		}
		r.mu.Unlock()
		if more {
			continue
		}
		select {
		case <-r.stopCh:
			return
		case <-kick:
		case <-hb.C:
		}
	}
}

// HandleAppend is the AppendEntries RPC handler.
func (r *Raft) HandleAppend(a *AppendArgs) *AppendReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a.Term < r.term {
		return &AppendReply{Term: r.term}
	}
	if a.Term > r.term || r.role != Follower {
		r.stepDownLocked(a.Term)
	}
	r.leaderID = a.LeaderID
	r.lastLeaderContact = time.Now()
	r.resetElectionTimer()
	reply := &AppendReply{Term: r.term}

	if a.PrevLogIndex > r.lastIndex() {
		reply.ConflictIndex = r.lastIndex() + 1
		return reply
	}
	if t := r.log[a.PrevLogIndex].Term; t != a.PrevLogTerm {
		// Skip back over the whole conflicting term in one round trip.
		i := a.PrevLogIndex
		for i > 1 && r.log[i-1].Term == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}
	for j, e := range a.Entries {
		idx := a.PrevLogIndex + 1 + uint64(j)
		if idx <= r.lastIndex() {
			if r.log[idx].Term == e.Term {
				continue // already have it
			}
			if idx <= r.commitIndex {
				panic(fmt.Sprintf("raft %d: refusing to truncate committed index %d", r.cfg.ID, idx))
			}
			r.log = r.log[:idx]
			if err := r.store.rewrite(r.log[1:]); err != nil {
				panic(fmt.Sprintf("raft: rewriting log: %v", err))
			}
		}
		r.log = append(r.log, a.Entries[j:]...)
		if err := r.store.append(a.Entries[j:]); err != nil {
			panic(fmt.Sprintf("raft: persisting log: %v", err))
		}
		break
	}
	if a.LeaderCommit > r.commitIndex {
		r.commitIndex = max(r.commitIndex, min(a.LeaderCommit, a.PrevLogIndex+uint64(len(a.Entries))))
		r.applyCond.Broadcast()
	}
	reply.Success = true
	return reply
}

// advanceCommitLocked commits the highest index stored on a majority, but only
// if it belongs to the current term (Raft §5.4.2).
func (r *Raft) advanceCommitLocked() {
	if r.role != Leader {
		return
	}
	for n := r.lastIndex(); n > r.commitIndex; n-- {
		if r.log[n].Term != r.term {
			break // older terms are committed indirectly
		}
		count := 0
		if r.durableIndex >= n {
			count++ // the leader's own copy counts once it is on disk
		}
		for id, m := range r.matchIndex {
			if id != r.cfg.ID && m >= n {
				count++
			}
		}
		if count > len(r.cfg.Peers)/2 {
			r.commitIndex = n
			r.applyCond.Broadcast()
			// Tell followers right away instead of on the next heartbeat, so
			// their replicas (and the clients reading from them) catch up fast.
			r.kickAllLocked()
			return
		}
	}
}

// applier delivers committed entries to the state machine in order.
func (r *Raft) applier() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		for !r.stopped && r.lastApplied >= r.commitIndex {
			r.applyCond.Wait()
		}
		if r.stopped {
			return
		}
		start, end := r.lastApplied+1, r.commitIndex
		entries := append([]Entry(nil), r.log[start:end+1]...)
		r.mu.Unlock()
		for _, e := range entries {
			select {
			case r.applyCh <- ApplyMsg{Index: e.Index, Term: e.Term, Data: e.Data}:
			case <-r.stopCh:
				r.mu.Lock()
				return
			}
		}
		r.mu.Lock()
		r.lastApplied = end
	}
}

// ---------------------------------------------------------------- helpers

func (r *Raft) lastIndex() uint64 { return r.log[len(r.log)-1].Index }
func (r *Raft) lastTerm() uint64  { return r.log[len(r.log)-1].Term }

func (r *Raft) persistHardStateLocked() {
	if err := r.store.saveHardState(hardState{Term: r.term, VotedFor: r.votedFor}); err != nil {
		panic(fmt.Sprintf("raft: persisting hard state: %v", err))
	}
}
