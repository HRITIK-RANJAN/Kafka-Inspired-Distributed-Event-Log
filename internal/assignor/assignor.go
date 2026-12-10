// Package assignor splits a topic's partitions among the members of a consumer
// group. Each strategy is a pure function: given the sorted members it returns
// member → partitions, every partition owned by exactly one member.
//
//	range       contiguous, near-equal ranges (members 0..k get one extra if uneven)
//	roundrobin  partition i goes to member i mod members
//	sticky      keep as much of the previous assignment as balance allows, so a
//	            membership change moves the fewest partitions
package assignor

import (
	"slices"
	"sort"
)

const (
	Range      = "range"
	RoundRobin = "roundrobin"
	Sticky     = "sticky"
)

// Valid reports whether name is a known strategy.
func Valid(name string) bool { return name == Range || name == RoundRobin || name == Sticky }

// Assign runs strategy name over members (sorted) and partitions 0..n-1.
// prev is the previous assignment; only sticky uses it.
func Assign(name string, members []string, n int, prev map[string][]int) map[string][]int {
	switch name {
	case RoundRobin:
		return roundRobin(members, n)
	case Sticky:
		return sticky(members, n, prev)
	default:
		return rangeAssign(members, n)
	}
}

func rangeAssign(members []string, n int) map[string][]int {
	out := map[string][]int{}
	if len(members) == 0 {
		return out
	}
	per, extra := n/len(members), n%len(members)
	next := 0
	for i, m := range members {
		cnt := per
		if i < extra {
			cnt++
		}
		for range cnt {
			out[m] = append(out[m], next)
			next++
		}
	}
	return out
}

func roundRobin(members []string, n int) map[string][]int {
	out := map[string][]int{}
	if len(members) == 0 {
		return out
	}
	for p := range n {
		m := members[p%len(members)]
		out[m] = append(out[m], p)
	}
	return out
}

func sticky(members []string, n int, prev map[string][]int) map[string][]int {
	out := map[string][]int{}
	if len(members) == 0 {
		return out
	}
	floor, extra := n/len(members), n%len(members)

	// Valid previous ownership: a partition counts for its first present owner.
	owned := map[string][]int{}
	taken := map[int]bool{}
	for _, m := range members {
		for _, p := range prev[m] {
			if p >= 0 && p < n && !taken[p] {
				taken[p] = true
				owned[m] = append(owned[m], p)
			}
		}
		slices.Sort(owned[m])
	}

	// Members that already hold the most partitions get the larger quotas.
	order := slices.Clone(members)
	sort.SliceStable(order, func(i, j int) bool { return len(owned[order[i]]) > len(owned[order[j]]) })
	quota := map[string]int{}
	for i, m := range order {
		quota[m] = floor
		if i < extra {
			quota[m]++
		}
	}

	// Keep up to quota of what each member had; everything else is up for grabs.
	kept := map[int]bool{}
	for _, m := range members {
		keep := owned[m]
		if len(keep) > quota[m] {
			keep = keep[:quota[m]]
		}
		out[m] = slices.Clone(keep)
		for _, p := range keep {
			kept[p] = true
		}
	}
	var free []int
	for p := range n {
		if !kept[p] {
			free = append(free, p)
		}
	}
	for _, m := range members {
		for len(out[m]) < quota[m] && len(free) > 0 {
			out[m] = append(out[m], free[0])
			free = free[1:]
		}
		slices.Sort(out[m])
	}
	for m, ps := range out {
		if len(ps) == 0 {
			delete(out, m)
		}
	}
	return out
}
