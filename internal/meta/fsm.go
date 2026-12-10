// Package meta is the ownership service: a 3-node Raft group whose
// replicated state machine (this file) records brokers, partition leaders,
// leader epochs, in-sync replica sets, consumer-group assignments and
// committed offsets. Because every change is a committed Raft entry, two
// metadata nodes can never disagree about who leads a partition.
package meta

import (
	"cmp"
	"fmt"
	"slices"

	"kafkalog/internal/assignor"
	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

// Command is one Raft log entry.
type Command struct {
	Op string `json:"op"`

	Broker      int    `json:"broker,omitempty"`
	Addr        string `json:"addr,omitempty"`
	Incarnation int64  `json:"incarnation,omitempty"`

	Topic       string `json:"topic,omitempty"`
	Partitions  int    `json:"partitions,omitempty"`
	Replication int    `json:"replication,omitempty"`

	TP     proto.TP `json:"tp"`
	Epoch  uint64   `json:"epoch,omitempty"`  // expected current epoch (conditional updates)
	Leader int      `json:"leader,omitempty"` // for alter-isr: the requesting leader
	ISR    []int    `json:"isr,omitempty"`
	Dead   []int    `json:"dead,omitempty"` // brokers that must not be chosen as leader

	Group      string        `json:"group,omitempty"`
	Assignor   string        `json:"assignor,omitempty"`
	Member     string        `json:"member,omitempty"`
	Generation uint64        `json:"generation,omitempty"`
	Offsets    map[int]int64 `json:"offsets,omitempty"`
}

const (
	OpRegisterBroker = "register-broker"
	OpCreateTopic    = "create-topic"
	OpElect          = "elect"
	OpAlterISR       = "alter-isr"
	OpJoin           = "join"
	OpLeave          = "leave"
	OpCommit         = "commit"
)

// FSM is the deterministic state machine. It is not safe for concurrent use.
type FSM struct {
	md proto.Metadata
	// Rebalances counts generation bumps since this node started replaying
	// the log (a diagnostic, not part of the replicated state).
	Rebalances uint64
}

func NewFSM() *FSM {
	return &FSM{md: proto.Metadata{
		Brokers: map[int]proto.Broker{}, Topics: map[string]int{}, Groups: map[string]*proto.Group{},
	}}
}

// Metadata returns a deep copy of the current state.
func (f *FSM) Metadata() *proto.Metadata {
	md := f.md
	md.Brokers = map[int]proto.Broker{}
	for k, v := range f.md.Brokers {
		md.Brokers[k] = v
	}
	md.Topics = map[string]int{}
	for k, v := range f.md.Topics {
		md.Topics[k] = v
	}
	md.Partitions = make([]proto.Partition, len(f.md.Partitions))
	for i, p := range f.md.Partitions {
		p.Replicas, p.ISR = slices.Clone(p.Replicas), slices.Clone(p.ISR)
		md.Partitions[i] = p
	}
	md.Groups = map[string]*proto.Group{}
	for k, g := range f.md.Groups {
		c := *g
		c.Members = slices.Clone(g.Members)
		c.Assignment = map[string][]int{}
		for m, ps := range g.Assignment {
			c.Assignment[m] = slices.Clone(ps)
		}
		c.Offsets = map[int]int64{}
		for p, o := range g.Offsets {
			c.Offsets[p] = o
		}
		md.Groups[k] = &c
	}
	return &md
}

// Version is the metadata version (bumped on every successful change).
func (f *FSM) Version() uint64 { return f.md.Version }

// Apply executes one command. Rejections are returned as *rpc.Error and do
// not change the state.
func (f *FSM) Apply(c *Command) error {
	var err error
	switch c.Op {
	case OpRegisterBroker:
		err = f.registerBroker(c)
	case OpCreateTopic:
		err = f.createTopic(c)
	case OpElect:
		err = f.elect(c)
	case OpAlterISR:
		err = f.alterISR(c)
	case OpJoin:
		err = f.join(c)
	case OpLeave:
		err = f.leave(c)
	case OpCommit:
		err = f.commit(c)
	default:
		err = fmt.Errorf("unknown op %q", c.Op)
	}
	if err == nil {
		f.md.Version++
	}
	return err
}

func (f *FSM) registerBroker(c *Command) error {
	old, known := f.md.Brokers[c.Broker]
	f.md.Brokers[c.Broker] = proto.Broker{ID: c.Broker, Addr: c.Addr, Incarnation: c.Incarnation}
	if known && old.Incarnation != c.Incarnation {
		// The broker restarted. Whatever it led, it led as a previous
		// incarnation: move leadership to another in-sync replica now rather
		// than trusting a process that lost its in-memory replication state.
		for i := range f.md.Partitions {
			if p := &f.md.Partitions[i]; p.Leader == c.Broker {
				f.electLocked(p, []int{c.Broker})
			}
		}
	}
	return nil
}

func (f *FSM) createTopic(c *Command) error {
	if _, ok := f.md.Topics[c.Topic]; ok {
		return &rpc.Error{Code: "TopicExists", Msg: c.Topic}
	}
	brokers := make([]int, 0, len(f.md.Brokers))
	for id := range f.md.Brokers {
		brokers = append(brokers, id)
	}
	slices.Sort(brokers)
	if c.Partitions < 1 || c.Replication < 1 || c.Replication > len(brokers) {
		return rpc.Errorf("InvalidReplication", "%d partitions x %d replicas with %d brokers", c.Partitions, c.Replication, len(brokers))
	}
	f.md.Topics[c.Topic] = c.Partitions
	for p := range c.Partitions {
		var replicas []int
		for r := range c.Replication {
			replicas = append(replicas, brokers[(p+r)%len(brokers)]) // round-robin leaders
		}
		f.md.Partitions = append(f.md.Partitions, proto.Partition{
			TP: proto.TP{Topic: c.Topic, Partition: p}, Replicas: replicas,
			Leader: replicas[0], Epoch: 1, ISR: slices.Sorted(slices.Values(replicas)),
		})
	}
	return nil
}

// elect replaces a partition's leader, if the caller's view (Epoch) is current.
func (f *FSM) elect(c *Command) error {
	p := f.md.Partition(c.TP)
	if p == nil {
		return &rpc.Error{Code: proto.ErrUnknown, Msg: c.TP.String()}
	}
	if p.Epoch != c.Epoch {
		return rpc.Errorf(proto.ErrStaleEpoch, "epoch is %d, not %d", p.Epoch, c.Epoch)
	}
	f.electLocked(p, c.Dead)
	return nil
}

// electLocked picks the first replica (preference order) that is in the ISR
// and not dead, and bumps the epoch. Only in-sync replicas are eligible, so the
// new leader holds every committed record. Dead brokers leave the ISR. With no
// eligible replica the partition goes offline (Leader -1) and keeps its ISR,
// so it can come back when one of those replicas returns.
func (f *FSM) electLocked(p *proto.Partition, dead []int) {
	p.Epoch++
	p.Leader = -1
	for _, r := range p.Replicas {
		if p.InISR(r) && !slices.Contains(dead, r) {
			p.Leader = r
			break
		}
	}
	if p.Leader != -1 {
		p.ISR = slices.DeleteFunc(p.ISR, func(r int) bool { return slices.Contains(dead, r) })
	}
}

func (f *FSM) alterISR(c *Command) error {
	p := f.md.Partition(c.TP)
	if p == nil {
		return &rpc.Error{Code: proto.ErrUnknown, Msg: c.TP.String()}
	}
	if p.Epoch != c.Epoch || p.Leader != c.Leader {
		return rpc.Errorf(proto.ErrStaleEpoch, "leader %d epoch %d; request from %d at epoch %d", p.Leader, p.Epoch, c.Leader, c.Epoch)
	}
	if !slices.Contains(c.ISR, c.Leader) {
		return rpc.Errorf("InvalidISR", "ISR %v must contain the leader", c.ISR)
	}
	for _, r := range c.ISR {
		if !slices.Contains(p.Replicas, r) {
			return rpc.Errorf("InvalidISR", "%d is not a replica", r)
		}
	}
	p.ISR = slices.Sorted(slices.Values(c.ISR))
	return nil
}

func (f *FSM) group(name string) *proto.Group {
	g := f.md.Groups[name]
	if g == nil {
		g = &proto.Group{Assignment: map[string][]int{}, Offsets: map[int]int64{}}
		f.md.Groups[name] = g
	}
	return g
}

// join adds (or re-adds) a member; every membership change starts a new
// generation, which fences all commits from the previous one.
func (f *FSM) join(c *Command) error {
	if _, ok := f.md.Topics[c.Topic]; !ok {
		return &rpc.Error{Code: proto.ErrUnknown, Msg: c.Topic}
	}
	if c.Assignor != "" && !assignor.Valid(c.Assignor) {
		return rpc.Errorf("UnknownAssignor", "%q is not range, roundrobin or sticky", c.Assignor)
	}
	g := f.group(c.Group)
	if g.Topic != "" && g.Topic != c.Topic {
		return rpc.Errorf("InconsistentGroup", "group %s consumes %s", c.Group, g.Topic)
	}
	g.Topic = c.Topic
	if g.Assignor == "" { // the member that creates the group picks the strategy
		g.Assignor = cmp.Or(c.Assignor, assignor.Range)
	}
	if !slices.Contains(g.Members, c.Member) {
		g.Members = append(g.Members, c.Member)
		slices.Sort(g.Members)
	}
	f.rebalance(g)
	return nil
}

func (f *FSM) leave(c *Command) error {
	g := f.md.Groups[c.Group]
	if g == nil || !slices.Contains(g.Members, c.Member) {
		return &rpc.Error{Code: "UnknownMember", Msg: c.Member}
	}
	g.Members = slices.DeleteFunc(g.Members, func(m string) bool { return m == c.Member })
	f.rebalance(g)
	return nil
}

// rebalance bumps the generation and reassigns the partitions with the
// group's strategy. Sticky keeps each partition with its current member where
// balance allows, so a membership change moves as few partitions as possible.
func (f *FSM) rebalance(g *proto.Group) {
	g.Generation++
	f.Rebalances++
	g.Assignment = assignor.Assign(g.Assignor, g.Members, f.md.Topics[g.Topic], g.Assignment)
}

// commit stores offsets, but only from a member of the current generation
// for partitions it owns in that generation.
func (f *FSM) commit(c *Command) error {
	g := f.md.Groups[c.Group]
	if g == nil || g.Generation != c.Generation {
		cur := uint64(0)
		if g != nil {
			cur = g.Generation
		}
		return rpc.Errorf(proto.ErrIllegalGeneration, "generation is %d, commit from %d", cur, c.Generation)
	}
	owned := g.Assignment[c.Member]
	for p := range c.Offsets {
		if !slices.Contains(owned, p) {
			return rpc.Errorf(proto.ErrNotAssigned, "partition %d is not assigned to %s", p, c.Member)
		}
	}
	for p, o := range c.Offsets {
		g.Offsets[p] = o
	}
	return nil
}
