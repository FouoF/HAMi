/*
Copyright 2026 The HAMi Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package topology

import (
	"cmp"
	"slices"
	"time"
)

const (
	// MaxSearchStates bounds the fallback search used when the
	// fast capacity match produces a concrete set that the device simulation
	// rejects. The fast path handles the ordinary case; the fallback only
	// explores alternative placements after a heterogeneous conflict.
	MaxSearchStates = 65536

	// MaxJointRejections bounds how many complete assignments of
	// one Filter call may fail the joint check. A quota that is too small
	// fails every assignment, and Filter holds allocLock while it searches.
	MaxJointRejections = 1024

	// MaxSearchTime bounds the fallback searches of one Filter call,
	// which blocks every other Filter through allocLock meanwhile.
	MaxSearchTime = 3 * time.Second
)

// DomainFit is the per-domain form of topologyGangNodeFit. The
// admission flags are built once per domain so matching does not repeatedly
// scan the original member index slices.
type DomainFit struct {
	Admits   []bool
	Capacity int
}

// assignmentFits re-simulates every node assignment produced by the
// capacity matching. capacity is only a greedy count, so a heterogeneous match
// must not be accepted until its concrete member set has been checked.
func assignmentFits(assigned map[string][]int, verify func(string, []int) bool) bool {
	for nodeID, members := range assigned {
		if !verify(nodeID, members) {
			return false
		}
	}
	return true
}

// Assign returns the member assignment for a domain. An
// empty pinnedNode performs the unpinned feasibility check. A non-empty one
// reserves member 0 on that node first, then matches the remaining members.
// The fast matcher is a capacity-only bipartite match. If its concrete
// assignment does not pass the optional device verification, search alternative
// placements for the same anchor rather than rejecting a domain that can still
// hold the gang in a different partition.
func Assign(nodes []string, fits map[string]DomainFit, pinnedNode string, remaining int, verifiers ...func(string, []int) bool) (map[string][]int, bool) {
	return AssignWithin(nodes, fits, pinnedNode, remaining, nil, verifiers...)
}

// AssignWithin is Assign with a
// caller-owned search budget. topologyGangFeasibleNodes shares one budget
// across all domains and anchors of a filter call.
func AssignWithin(nodes []string, fits map[string]DomainFit, pinnedNode string, remaining int, budget *SearchBudget, verifiers ...func(string, []int) bool) (map[string][]int, bool) {
	var verify func(string, []int) bool
	if len(verifiers) > 0 {
		verify = verifiers[0]
	}
	if budget == nil {
		budget = &SearchBudget{}
	}
	if budget.stopped() {
		return nil, false
	}
	assigned, matched := match(nodes, fits, pinnedNode, remaining, budget)
	if matched && accepted(assigned, verify, budget.Joint) {
		return assigned, true
	}
	if verify == nil || budget.stopped() {
		return nil, false
	}
	// The fast matcher uses a greedy per-node capacity count, which is only
	// a lower bound for heterogeneous members. A capacity miss can therefore
	// still have a valid partition; let the verified search decide.
	return search(nodes, fits, pinnedNode, remaining, verify, budget)
}

// match is the fast capacity matcher. Each node may host at
// most the number of members its shared-usage simulation admitted, and an
// augmenting path lets a member displace another member from a node that is
// already full. Member 0 is pinned to its anchor and cannot be displaced.
func match(nodes []string, fits map[string]DomainFit, pinnedNode string, remaining int, budget *SearchBudget) (map[string][]int, bool) {
	if remaining <= 0 {
		return nil, false
	}
	assigned := make(map[string][]int, len(nodes))
	capacity := make(map[string]int, len(nodes))
	for _, nodeID := range nodes {
		capacity[nodeID] = fits[nodeID].Capacity
	}
	start := 0
	if pinnedNode != "" {
		pinned, ok := fits[pinnedNode]
		if !ok || pinned.Capacity == 0 || !pinned.Admits[0] {
			return nil, false
		}
		assigned[pinnedNode] = []int{0}
		start = 1
	}
	if remaining == 1 && pinnedNode != "" {
		return assigned, true
	}
	var assign func(member int, visited []bool) bool
	assign = func(member int, visited []bool) bool {
		if budget.stopped() {
			return false
		}
		for index, nodeID := range nodes {
			nodeFit := fits[nodeID]
			if visited[index] || member >= len(nodeFit.Admits) || !nodeFit.Admits[member] {
				continue
			}
			visited[index] = true
			if len(assigned[nodeID]) < capacity[nodeID] {
				assigned[nodeID] = append(assigned[nodeID], member)
				return true
			}
			for _, displaced := range slices.Clone(assigned[nodeID]) {
				if pinnedNode != "" && displaced == 0 {
					// Member 0 is the current Pod. It must stay on the anchor.
					continue
				}
				if !assign(displaced, visited) {
					if budget.stopped() {
						return false
					}
					continue
				}
				assigned[nodeID] = slices.DeleteFunc(assigned[nodeID], func(existing int) bool {
					return existing == displaced
				})
				assigned[nodeID] = append(assigned[nodeID], member)
				return true
			}
		}
		return false
	}
	for member := start; member < remaining; member++ {
		if !assign(member, make([]bool, len(nodes))) {
			return nil, false
		}
	}
	return assigned, true
}

// search explores alternative member-to-node assignments
// after concrete device verification rejects the fast match. Members are tried
// fewest-candidates-first to prune early, while each node set is verified in
// member-index order because that is the order the scheduler will place them.
func search(nodes []string, fits map[string]DomainFit, pinnedNode string, remaining int, verify func(string, []int) bool, budget *SearchBudget) (map[string][]int, bool) {
	if remaining <= 0 {
		return nil, false
	}
	if budget == nil {
		budget = &SearchBudget{}
	}
	assigned := make(map[string][]int, len(nodes))
	start := 0
	if pinnedNode != "" {
		pinned, ok := fits[pinnedNode]
		if !ok || pinned.Capacity == 0 || !pinned.Admits[0] {
			return nil, false
		}
		assigned[pinnedNode] = []int{0}
		if !verify(pinnedNode, assigned[pinnedNode]) {
			return nil, false
		}
		start = 1
	}
	if start >= remaining {
		return assigned, true
	}

	type memberChoice struct {
		member int
		nodes  []string
	}
	choices := make([]memberChoice, 0, remaining-start)
	for member := start; member < remaining; member++ {
		if budget.stopped() {
			return nil, false
		}
		candidateNodes := make([]string, 0, len(nodes))
		for _, nodeID := range nodes {
			nodeFit := fits[nodeID]
			if nodeFit.Capacity > 0 && member < len(nodeFit.Admits) && nodeFit.Admits[member] {
				candidateNodes = append(candidateNodes, nodeID)
			}
		}
		if len(candidateNodes) == 0 {
			return nil, false
		}
		choices = append(choices, memberChoice{member: member, nodes: candidateNodes})
	}
	slices.SortStableFunc(choices, func(a, b memberChoice) int {
		if len(a.nodes) != len(b.nodes) {
			return len(a.nodes) - len(b.nodes)
		}
		return cmp.Or(budget.ClassOf(a.member)-budget.ClassOf(b.member), a.member-b.member)
	})

	maxMembers := make(map[string]int, len(nodes))
	for _, nodeID := range nodes {
		if budget.stopped() {
			return nil, false
		}
		maxMembers[nodeID] = admittedCount(fits[nodeID])
	}

	var search func(index, from int) bool
	search = func(index, from int) bool {
		if index == len(choices) {
			if budget.Joint == nil || budget.Joint(assigned) {
				return true
			}
			budget.JointRejections++
			return false
		}
		choice := choices[index]
		// An interchangeable predecessor already tried the earlier nodes, and
		// swapping the two would repeat the same assignment.
		if index == 0 || budget.ClassOf(choices[index-1].member) != budget.ClassOf(choice.member) {
			from = 0
		}
		for at := from; at < len(choice.nodes); at++ {
			nodeID := choice.nodes[at]
			// capacity is a greedy lower bound, not an upper bound. The
			// verified search must be able to place a larger heterogeneous
			// subset, so bound by the number of members that node admits.
			if len(assigned[nodeID]) >= maxMembers[nodeID] {
				continue
			}
			if !budget.Spend() {
				return false
			}
			previous := assigned[nodeID]
			next := append(slices.Clip(previous), choice.member)
			slices.Sort(next)
			if !verify(nodeID, next) {
				continue
			}
			assigned[nodeID] = next
			if search(index+1, at) {
				return true
			}
			assigned[nodeID] = previous
		}
		return false
	}
	if !search(0, 0) {
		return nil, false
	}
	return assigned, true
}

// SearchBudget bounds the fallback searches of one gang filter
// call. Sharing it keeps a wide domain from multiplying the exponential search
// by its number of anchors. Once exhausted the search fails closed.
type SearchBudget struct {
	// Stop optionally interrupts both fast matching and fallback search.
	// The extender leaves it nil and only bounds the fallback.
	Stop     func() bool
	Attempts int
	// joint rechecks a complete assignment for quota and fleet-wide devices.
	// Per-node verification cannot see those, because each node is simulated
	// from its own usage copy.
	Joint           func(map[string][]int) bool
	JointRejections int
	// classes gives interchangeable members the same number.
	Classes  []int
	Deadline time.Time
}

func accepted(assigned map[string][]int, verify func(string, []int) bool, joint func(map[string][]int) bool) bool {
	if verify != nil && !assignmentFits(assigned, verify) {
		return false
	}
	return joint == nil || joint(assigned)
}

func (b *SearchBudget) stopped() bool {
	return b.Stop != nil && b.Stop()
}

func (b *SearchBudget) Spend() bool {
	if b.stopped() {
		return false
	}
	if b.Deadline.IsZero() {
		b.Deadline = time.Now().Add(MaxSearchTime)
	}
	b.Attempts++
	return b.Attempts <= MaxSearchStates && time.Now().Before(b.Deadline) && b.JointRejections < MaxJointRejections
}

func (b *SearchBudget) ClassOf(member int) int {
	if b == nil || b.Classes == nil {
		return member
	}
	return b.Classes[member]
}

func admittedCount(fit DomainFit) int {
	count := 0
	for _, admitted := range fit.Admits {
		if admitted {
			count++
		}
	}
	return count
}
