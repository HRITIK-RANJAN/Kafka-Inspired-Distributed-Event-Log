package client

import "testing"

func TestPartitionForIsStableAndInRange(t *testing.T) {
	seen := map[int]bool{}
	for i := 0; i < 1000; i++ {
		key := "key-" + string(rune('a'+i%26)) + string(rune('a'+i/26%26))
		p := PartitionFor(key, 6)
		if p < 0 || p >= 6 || p != PartitionFor(key, 6) {
			t.Fatalf("%s -> %d", key, p)
		}
		seen[p] = true
	}
	if len(seen) != 6 {
		t.Fatalf("keys reached only partitions %v", seen)
	}
}

func TestNewPIDIsNonZeroAndVaries(t *testing.T) {
	a, b := newPID(), newPID()
	if a == 0 || b == 0 || a == b {
		t.Fatalf("%d %d", a, b)
	}
}
