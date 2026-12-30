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

package devicescheduling

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/topology"
)

var _ fwk.PlacementGeneratePlugin = (*Plugin)(nil)
var _ fwk.PlacementScorePlugin = (*Plugin)(nil)

const (
	limitTime       = "time"
	limitPlacements = "placements"
)

type jointSearch struct {
	deadline    time.Time
	exhausted   string
	plugin      *Plugin
	pods        []*corev1.Pod
	requests    []*request
	hosts       []hostRequest
	constraints *constraints
	ctx         context.Context
	failure     *fwk.Status
}

// Stop cooperatively between units of work. A vendor Fit already in progress
// must return before the search can stop. Only complete plans are published.
func (s *jointSearch) stopped() bool {
	if s.failure != nil || s.exhausted != "" {
		return true
	}
	if err := s.ctx.Err(); err != nil {
		s.failure = fwk.AsStatus(err)
		return true
	}
	if !time.Now().Before(s.deadline) {
		s.exhausted = limitTime
		return true
	}
	return false
}

func (s *jointSearch) selectMember(index int, name string, trials tentative) (*assignment, float64) {
	if s.stopped() {
		return nil, 0
	}
	pod, r := s.pods[index], s.requests[index]
	if r.attempt == "" {
		return &assignment{node: name}, 0
	}
	c, st := s.plugin.evaluate(r, pod, s.constraints.nodes[name], trials)
	if st != nil {
		if st.Code() == fwk.Error {
			s.failure = st
		}
		return nil, 0
	}
	trials[pod.UID] = cache.NewRecord(pod, name, r.attempt, c.devices)
	score := float64(allocator.Score(name, c.before, c.devices, r.policy).Score)
	if policy.NodePolicyUsesSpread(r.policy) {
		score = -score
	}
	return &assignment{node: name, devices: c.devices}, score
}

// Fit each member alone and then greedily on top of earlier members. The
// second count seeds the fast matcher but never limits fallback search.
func (s *jointSearch) capacity(name string) topology.DomainFit {
	f := topology.DomainFit{Admits: make([]bool, len(s.pods))}
	node := s.constraints.nodes[name]
	base := availableHost(node)
	free := base
	trials := tentative{}
	for i, pod := range s.pods {
		if s.stopped() {
			return f
		}
		h := s.hosts[i]
		match, err := h.matches(s.ctx, pod, node.Node())
		if err != nil {
			s.failure = fwk.NewStatus(fwk.UnschedulableAndUnresolvable, fmt.Sprintf("node affinity for %s/%s: %v", pod.Namespace, pod.Name, err))
			return f
		}
		if !match || !base.fits(h) {
			continue
		}
		if free.fits(h) {
			if a, _ := s.selectMember(i, name, trials); a != nil {
				free.consume(h)
				f.Admits[i] = true
				f.Capacity++
				continue
			}
		}
		if f.Capacity > 0 {
			a, _ := s.selectMember(i, name, tentative{})
			f.Admits[i] = a != nil
		}
	}
	return f
}

func (s *jointSearch) verify(name string, indices []int) bool {
	// Admits already checked static constraints. Recompute joint usage for
	// this exact subset, which may differ from the greedy capacity probe.
	free := availableHost(s.constraints.nodes[name])
	trials := tentative{}
	for _, i := range slices.Sorted(slices.Values(indices)) {
		if !free.fits(s.hosts[i]) {
			return false
		}
		free.consume(s.hosts[i])
		if a, _ := s.selectMember(i, name, trials); a == nil {
			return false
		}
	}
	return true
}

// Replaying in framework order shares quota and remote capacity between
// nodes. Only complete assignments that pass this replay are published.
func (s *jointSearch) replay(assigned map[string][]int) *jointPlan {
	names := make([]string, len(s.pods))
	for name, indices := range assigned {
		for _, i := range indices {
			names[i] = name
		}
	}
	trials := tentative{}
	plan := &jointPlan{members: make(map[k8stypes.UID]*assignment, len(names))}
	peers := slices.Clone(s.constraints.placed)
	for i, name := range names {
		if name == "" {
			return nil
		}
		a, score := s.selectMember(i, name, trials)
		if a == nil {
			return nil
		}
		plan.members[s.pods[i].UID] = a
		plan.score += score + s.constraints.bonus(name, peers)
		peers = append(peers, name)
	}
	plan.score /= float64(len(names))
	return plan
}

func (p *Plugin) GeneratePlacements(ctx context.Context, state fwk.PodGroupCycleState, group fwk.PodGroupInfo, parent *fwk.Placement) (*fwk.GeneratePlacementsResult, *fwk.Status) {
	start := time.Now()
	removed, err := p.groupVictims(state, parent.Nodes)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	pods := group.GetAllUnscheduledPods()
	if !slices.ContainsFunc(pods, needsPlacement) {
		return &fwk.GeneratePlacementsResult{Placements: []*fwk.Placement{parent}}, nil
	}
	search := jointSearch{ctx: ctx, plugin: p, pods: pods, deadline: start.Add(p.placementLimits.MaxSearchTime)}
	result, status := search.run(state, group, parent, removed)
	m := &p.placementMetrics
	m.duration.Observe(time.Since(start).Seconds())
	count := 0
	if result != nil {
		count = len(result.Placements)
	}
	m.candidates.Observe(float64(count))
	if search.exhausted != "" {
		m.exhausted.WithLabelValues(search.exhausted).Inc()
	}
	if !status.IsSuccess() || count > 0 {
		return result, status
	}
	if err := ctx.Err(); err != nil {
		return nil, fwk.AsStatus(err)
	}

	// In Kubernetes 1.38 an empty result skips DRA PreFilter initialization
	// and loses the rejecting plugin for queueing hints. Run a placement
	// that fails in Filter instead. It is never a real candidate.
	reason := "no feasible HAMi placement"
	if search.exhausted == limitTime {
		reason = "HAMi placement search timed out"
	}
	placeholder := &fwk.Placement{Name: "hami-no-plan", Nodes: parent.Nodes}
	plan := &jointPlan{members: make(map[k8stypes.UID]*assignment, len(pods))}
	rejected := &assignment{reject: reason}
	for _, pod := range pods {
		plan.members[pod.UID] = rejected
	}
	state.PlacementState(placeholder).Write(planKey, plan)
	return &fwk.GeneratePlacementsResult{Placements: []*fwk.Placement{placeholder}}, nil
}

func (s *jointSearch) run(state fwk.PodGroupCycleState, group fwk.PodGroupInfo, parent *fwk.Placement, removed map[k8stypes.UID]*corev1.Pod) (*fwk.GeneratePlacementsResult, *fwk.Status) {
	result := new(fwk.GeneratePlacementsResult)
	if s.stopped() {
		return result, s.failure
	}
	c, err := placementConstraints(group, parent, s.stopped)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	if s.stopped() {
		return result, s.failure
	}
	s.constraints = c
	// Parsing can block on informer synchronization. Bound the wait without
	// converting cancellation of the scheduling cycle into a successful search.
	parseCtx, cancel := context.WithDeadline(s.ctx, s.deadline)
	defer cancel()
	for _, pod := range s.pods {
		if s.stopped() {
			return result, s.failure
		}
		r, st := s.plugin.parseRequest(parseCtx, pod, parent.Nodes)
		if st != nil {
			if errors.Is(st.AsError(), context.DeadlineExceeded) && s.stopped() {
				return result, s.failure
			}
			return nil, st
		}
		r.removed = removed
		s.requests = append(s.requests, r)
		s.hosts = append(s.hosts, newHostRequest(pod))
	}
	s.generate(state, result)
	if s.failure != nil {
		return nil, s.failure
	}
	return result, nil
}

// Each accepted joint check is already a complete plan, including the
// initial unpinned domain probe. Publish it once and skip its anchor below.
func (s *jointSearch) generate(state fwk.PodGroupCycleState, result *fwk.GeneratePlacementsResult) {
	var anchor string
	budget := &topology.SearchBudget{Deadline: s.deadline, Stop: s.stopped}
	budget.Joint = func(assigned map[string][]int) bool {
		plan := s.replay(assigned)
		if plan == nil || s.stopped() {
			return false
		}
		selected := make(map[string]struct{})
		for _, member := range plan.members {
			selected[member.node] = struct{}{}
		}
		placement := &fwk.Placement{Name: fmt.Sprintf("hami-plan-%d", len(result.Placements))}
		for _, name := range slices.Sorted(maps.Keys(selected)) {
			placement.Nodes = append(placement.Nodes, s.constraints.nodes[name])
		}
		state.PlacementState(placement).Write(planKey, plan)
		result.Placements = append(result.Placements, placement)
		anchor = plan.members[s.pods[0].UID].node
		if len(result.Placements) >= s.plugin.placementLimits.MaxPlacements {
			s.exhausted = limitPlacements
		}
		return true
	}
	domains := s.constraints.domains(s.stopped)
	for _, domain := range slices.Sorted(maps.Keys(domains)) {
		names := domains[domain]
		slices.Sort(names)
		fits := make(map[string]topology.DomainFit, len(names))
		for _, name := range names {
			if s.stopped() {
				return
			}
			fits[name] = s.capacity(name)
		}
		if _, ok := topology.AssignWithin(names, fits, "", len(s.pods), budget, s.verify); !ok {
			continue
		}
		firstAnchor := anchor
		for _, name := range names {
			if s.stopped() {
				return
			}
			if name == firstAnchor || !fits[name].Admits[0] {
				continue
			}
			topology.AssignWithin(names, fits, name, len(s.pods), budget, s.verify)
		}
	}
}
