package meta

import (
	"slices"
	"testing"

	"kafkalog/internal/proto"
	"kafkalog/internal/rpc"
)

func setup(t *testing.T) *FSM {
	t.Helper()
	f := NewFSM()
	for id := 1; id <= 3; id++ {
		must(t, f.Apply(&Command{Op: OpRegisterBroker, Broker: id, Addr: "b", Incarnation: 1}))
	}
	must(t, f.Apply(&Command{Op: OpCreateTopic, Topic: "t", Partitions: 3, Replication: 3}))
	return f
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestCreateTopicSpreadsLeaders(t *testing.T) {
	f := setup(t)
	md := f.Metadata()
	var leaders []int
	for _, p := range md.Partitions {
		leaders = append(leaders, p.Leader)
		if len(p.ISR) != 3 || p.Epoch != 1 {
			t.Fatalf("partition %v", p)
		}
	}
	if !slices.Equal(leaders, []int{1, 2, 3}) {
		t.Fatalf("leaders %v", leaders)
	}
}

func TestElectChoosesInSyncReplicaAndBumpsEpoch(t *testing.T) {
	f := setup(t)
	tp := proto.TP{Topic: "t", Partition: 0} // replicas 1,2,3
	must(t, f.Apply(&Command{Op: OpAlterISR, TP: tp, Leader: 1, Epoch: 1, ISR: []int{1, 3}}))
	must(t, f.Apply(&Command{Op: OpElect, TP: tp, Epoch: 1, Dead: []int{1}}))
	p := f.Metadata().Partition(tp)
	if p.Leader != 3 || p.Epoch != 2 || !slices.Equal(p.ISR, []int{3}) {
		t.Fatalf("got %+v; broker 2 is not in sync and must not lead", p)
	}
	// A second, stale election attempt is rejected: no double failover.
	if err := f.Apply(&Command{Op: OpElect, TP: tp, Epoch: 1, Dead: []int{1}}); rpc.Code(err) != proto.ErrStaleEpoch {
		t.Fatalf("want StaleEpoch, got %v", err)
	}
}

func TestNoEligibleReplicaGoesOffline(t *testing.T) {
	f := setup(t)
	tp := proto.TP{Topic: "t", Partition: 1}
	must(t, f.Apply(&Command{Op: OpAlterISR, TP: tp, Leader: 2, Epoch: 1, ISR: []int{2}}))
	must(t, f.Apply(&Command{Op: OpElect, TP: tp, Epoch: 1, Dead: []int{2}}))
	p := f.Metadata().Partition(tp)
	if p.Leader != -1 || !slices.Equal(p.ISR, []int{2}) {
		t.Fatalf("got %+v; want offline with ISR kept (no unclean election)", p)
	}
}

func TestAlterISRFencedByEpoch(t *testing.T) {
	f := setup(t)
	tp := proto.TP{Topic: "t", Partition: 0}
	must(t, f.Apply(&Command{Op: OpElect, TP: tp, Epoch: 1, Dead: []int{1}}))
	err := f.Apply(&Command{Op: OpAlterISR, TP: tp, Leader: 1, Epoch: 1, ISR: []int{1}})
	if rpc.Code(err) != proto.ErrStaleEpoch {
		t.Fatalf("zombie leader's ISR change accepted: %v", err)
	}
}

func TestRestartedBrokerLosesLeadership(t *testing.T) {
	f := setup(t)
	must(t, f.Apply(&Command{Op: OpRegisterBroker, Broker: 2, Addr: "b", Incarnation: 2}))
	p := f.Metadata().Partition(proto.TP{Topic: "t", Partition: 1})
	if p.Leader == 2 || p.Epoch != 2 || p.InISR(2) {
		t.Fatalf("got %+v", p)
	}
}

func TestGroupGenerationsFenceCommits(t *testing.T) {
	f := setup(t)
	must(t, f.Apply(&Command{Op: OpJoin, Group: "g", Topic: "t", Member: "a"}))
	g := f.Metadata().Groups["g"]
	if g.Generation != 1 || len(g.Assignment["a"]) != 3 {
		t.Fatalf("%+v", g)
	}
	must(t, f.Apply(&Command{Op: OpCommit, Group: "g", Member: "a", Generation: 1, Offsets: map[int]int64{0: 10}}))
	must(t, f.Apply(&Command{Op: OpJoin, Group: "g", Topic: "t", Member: "b"}))
	g = f.Metadata().Groups["g"]
	if g.Generation != 2 || len(g.Assignment["a"])+len(g.Assignment["b"]) != 3 {
		t.Fatalf("%+v", g)
	}
	err := f.Apply(&Command{Op: OpCommit, Group: "g", Member: "a", Generation: 1, Offsets: map[int]int64{0: 99}})
	if rpc.Code(err) != proto.ErrIllegalGeneration {
		t.Fatalf("stale commit accepted: %v", err)
	}
	bOwns := g.Assignment["b"][0]
	err = f.Apply(&Command{Op: OpCommit, Group: "g", Member: "a", Generation: 2, Offsets: map[int]int64{bOwns: 5}})
	if rpc.Code(err) != proto.ErrNotAssigned {
		t.Fatalf("commit for unowned partition accepted: %v", err)
	}
	if f.Metadata().Groups["g"].Offsets[0] != 10 {
		t.Fatal("rejected commits must not change offsets")
	}
}

func TestDefaultAssignorIsRange(t *testing.T) {
	f := NewFSM()
	for id := 1; id <= 3; id++ {
		must(t, f.Apply(&Command{Op: OpRegisterBroker, Broker: id, Addr: "b", Incarnation: 1}))
	}
	must(t, f.Apply(&Command{Op: OpCreateTopic, Topic: "seven", Partitions: 7, Replication: 3}))
	for _, m := range []string{"a", "b", "c"} {
		must(t, f.Apply(&Command{Op: OpJoin, Group: "g", Topic: "seven", Member: m}))
	}
	g := f.Metadata().Groups["g"]
	if g.Assignor != "range" || !slices.Equal(g.Assignment["a"], []int{0, 1, 2}) || !slices.Equal(g.Assignment["c"], []int{5, 6}) {
		t.Fatalf("%+v", g)
	}
}

// The member that creates the group picks its strategy; later joins cannot change it.
func TestGroupStrategyIsFixedAtCreationAndSticky(t *testing.T) {
	f := setup(t)
	must(t, f.Apply(&Command{Op: OpCreateTopic, Topic: "twelve", Partitions: 12, Replication: 3}))
	must(t, f.Apply(&Command{Op: OpJoin, Group: "s", Topic: "twelve", Member: "a", Assignor: "sticky"}))
	must(t, f.Apply(&Command{Op: OpJoin, Group: "s", Topic: "twelve", Member: "b", Assignor: "range"}))
	must(t, f.Apply(&Command{Op: OpJoin, Group: "s", Topic: "twelve", Member: "c"}))
	g := f.Metadata().Groups["s"]
	if g.Assignor != "sticky" {
		t.Fatalf("assignor %q", g.Assignor)
	}
	before := f.Metadata().Groups["s"].Assignment
	must(t, f.Apply(&Command{Op: OpJoin, Group: "s", Topic: "twelve", Member: "d"}))
	after := f.Metadata().Groups["s"].Assignment
	moved := 0
	for m, ps := range after {
		for _, p := range ps {
			if !slices.Contains(before[m], p) {
				moved++
			}
		}
	}
	if moved != 3 {
		t.Fatalf("sticky join moved %d partitions, want 3 (%v → %v)", moved, before, after)
	}
	if err := f.Apply(&Command{Op: OpJoin, Group: "x", Topic: "twelve", Member: "a", Assignor: "bogus"}); rpc.Code(err) != "UnknownAssignor" {
		t.Fatalf("bogus assignor accepted: %v", err)
	}
}

func TestMetadataIsDeepCopy(t *testing.T) {
	f := setup(t)
	md := f.Metadata()
	md.Partitions[0].ISR[0] = 99
	if f.Metadata().Partitions[0].ISR[0] == 99 {
		t.Fatal("Metadata leaked internal state")
	}
}
