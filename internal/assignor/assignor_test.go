package assignor

import (
	"fmt"
	"slices"
	"testing"
)

func names(k int) []string {
	out := make([]string, k)
	for i := range out {
		out[i] = fmt.Sprintf("m%02d", i)
	}
	return out
}

// Every strategy gives each partition to exactly one member and stays balanced.
func TestEveryPartitionOwnedOnceAndBalanced(t *testing.T) {
	for _, name := range []string{Range, RoundRobin, Sticky} {
		for members := 1; members <= 9; members++ {
			for parts := 1; parts <= 20; parts++ {
				got := Assign(name, names(members), parts, nil)
				seen := map[int]string{}
				lo, hi := parts, 0
				for _, m := range names(members) {
					for _, p := range got[m] {
						if o, dup := seen[p]; dup {
							t.Fatalf("%s %dm %dp: partition %d owned by %s and %s", name, members, parts, p, o, m)
						}
						seen[p] = m
					}
					lo, hi = min(lo, len(got[m])), max(hi, len(got[m]))
				}
				if len(seen) != parts || hi-lo > 1 {
					t.Fatalf("%s %dm %dp: %d assigned, sizes %d..%d", name, members, parts, len(seen), lo, hi)
				}
			}
		}
	}
}

func TestRangeIsContiguousAndRoundRobinInterleaves(t *testing.T) {
	r := Assign(Range, names(3), 7, nil)
	if !slices.Equal(r["m00"], []int{0, 1, 2}) || !slices.Equal(r["m01"], []int{3, 4}) || !slices.Equal(r["m02"], []int{5, 6}) {
		t.Fatalf("range: %v", r)
	}
	rr := Assign(RoundRobin, names(3), 7, nil)
	if !slices.Equal(rr["m00"], []int{0, 3, 6}) || !slices.Equal(rr["m01"], []int{1, 4}) {
		t.Fatalf("roundrobin: %v", rr)
	}
}

// moved counts partitions whose owner changed between two assignments.
func moved(a, b map[string][]int) int {
	owner := map[int]string{}
	for m, ps := range a {
		for _, p := range ps {
			owner[p] = m
		}
	}
	n := 0
	for m, ps := range b {
		for _, p := range ps {
			if owner[p] != m {
				n++
			}
		}
	}
	return n
}

// Sticky moves only what balance requires; range and round-robin reshuffle.
func TestStickyMovesTheMinimum(t *testing.T) {
	const parts = 12
	cur := Assign(Sticky, names(3), parts, nil)

	// A fourth member joins: it must receive exactly its quota (3), taken from others.
	next := Assign(Sticky, names(4), parts, cur)
	if got := moved(cur, next); got != 3 {
		t.Fatalf("join moved %d partitions, want 3 (%v → %v)", got, cur, next)
	}
	if got := moved(cur, Assign(Range, names(4), parts, nil)); got <= 3 {
		t.Logf("range happened to move %d", got)
	}

	// A member leaves: only its partitions move.
	leaving := names(4)
	left := slices.DeleteFunc(slices.Clone(leaving), func(m string) bool { return m == "m01" })
	after := Assign(Sticky, left, parts, next)
	if got, want := moved(next, after), len(next["m01"]); got != want {
		t.Fatalf("leave moved %d partitions, want %d", got, want)
	}

	// Uneven split (7 partitions, 3 members) keeps what it can on a rejoin.
	a := Assign(Sticky, names(3), 7, nil)
	b := Assign(Sticky, names(3), 7, a)
	if moved(a, b) != 0 {
		t.Fatalf("stable group moved partitions: %v → %v", a, b)
	}
}

func TestStickyIgnoresStaleOwners(t *testing.T) {
	prev := map[string][]int{"gone": {0, 1, 2, 3}, "m00": {2, 99, -1}}
	got := Assign(Sticky, names(2), 4, prev)
	total := 0
	for _, ps := range got {
		total += len(ps)
	}
	if total != 4 || len(got["m00"]) != 2 || !slices.Contains(got["m00"], 2) {
		t.Fatalf("%v", got)
	}
}
