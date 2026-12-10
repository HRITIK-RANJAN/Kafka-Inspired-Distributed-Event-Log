package verify

import (
	"os"
	"path/filepath"
	"testing"

	"kafkalog/internal/proto"
)

func rec(off int64, value string) proto.Record { return proto.Record{Offset: off, Value: value} }

func TestLogFindsLostMisplacedDuplicatedAndMisordered(t *testing.T) {
	logs := map[int][]proto.Record{
		0: {rec(0, "p:a:1"), rec(1, "p:a:2"), rec(2, "p:a:2"), rec(3, "p:b:1")},
		1: {rec(0, "p:c:2"), rec(1, "p:c:1")}, // c:2 before c:1
	}
	acks := []Ack{
		{0, 0, "a", "p:a:1"},
		{0, 1, "a", "p:a:2"},
		{0, 9, "b", "p:b:1"}, // stored at 3, acknowledged at 9
		{1, 5, "d", "p:d:1"}, // never stored
	}
	r := Log(logs, acks)
	if r.Records != 6 || r.LostAcked != 1 || r.WrongOffset != 1 || r.Duplicates != 1 || r.OrderViolations != 1 {
		t.Fatalf("%+v", r)
	}
}

func TestLogOfACleanRunIsClean(t *testing.T) {
	logs := map[int][]proto.Record{0: {rec(0, "p:a:1"), rec(1, "p:a:2")}}
	r := Log(logs, []Ack{{0, 0, "a", "p:a:1"}, {0, 1, "a", "p:a:2"}})
	if r != (LogReport{Records: 2, Acked: 2}) {
		t.Fatalf("%+v", r)
	}
}

func TestConsumptionCountsSkippedAndRedelivered(t *testing.T) {
	d := Delivery{0: {0: 1, 1: 2, 2: 1}, 1: {5: 1, 6: 1}}
	// Partition 0 committed 4 but offset 3 was never processed: a skipped record.
	// Partition 1 starts at 5 (retention) and is fully processed.
	r := Consumption(d, map[int]int64{0: 4, 1: 7}, map[int]int64{0: 4, 1: 7}, map[int]int64{0: 0, 1: 5})
	if r.Committed != 6 || r.Skipped != 1 || r.Redelivered != 1 || r.Processed != 6 || r.Overcommit != 0 {
		t.Fatalf("%+v", r)
	}
	if r := Consumption(d, map[int]int64{0: 9}, map[int]int64{0: 4}, nil); r.Overcommit != 1 {
		t.Fatalf("overcommit not detected: %+v", r)
	}
}

func TestReadAcksAndSinks(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "p1.acked.jsonl"), []byte(`{"partition":2,"offset":7,"key":"k","value":"v"}`+"\n"), 0o644)
	os.WriteFile(filepath.Join(dir, "c1.sink"), []byte("2 7 k v\n2 7 k v\n3 0 k w\n"), 0o644)
	acks, err := ReadAcks(filepath.Join(dir, "*.acked.jsonl"))
	if err != nil || len(acks) != 1 || acks[0].Offset != 7 {
		t.Fatalf("%v %+v", err, acks)
	}
	d, err := ReadSinks(filepath.Join(dir, "*.sink"), filepath.Join(dir, "missing.sink"))
	if err != nil || d[2][7] != 2 || d[3][0] != 1 {
		t.Fatalf("%v %v", err, d)
	}
}
