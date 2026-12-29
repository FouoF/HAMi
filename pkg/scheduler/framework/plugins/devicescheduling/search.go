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
	"fmt"
	"maps"
	"slices"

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

type jointSearch struct {
	plugin      *Plugin
	pods        []*corev1.Pod
	requests    []*request
	hosts       []hostRequest
	constraints *constraints
	ctx         context.Context
	failure     *fwk.Status
}

func (s *jointSearch) selectMember(index int, name string, trials tentative) (*assignment, float64) {
	if s.ctx.Err() != nil {
		s.failure = fwk.AsStatus(s.ctx.Err())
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
	removed, err := p.groupVictims(state, parent.Nodes)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	pods := group.GetAllUnscheduledPods()
	if !slices.ContainsFunc(pods, needsPlacement) {
		return &fwk.GeneratePlacementsResult{Placements: []*fwk.Placement{parent}}, nil
	}
	c, err := placementConstraints(group, parent)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	search := jointSearch{ctx: ctx, plugin: p, pods: pods, constraints: c}
	for _, pod := range pods {
		r, st := p.parseRequest(ctx, pod, parent.Nodes)
		if st != nil {
			return nil, st
		}
		r.removed = removed
		search.requests = append(search.requests, r)
		search.hosts = append(search.hosts, newHostRequest(pod))
	}
	result := new(fwk.GeneratePlacementsResult)
	var verified *jointPlan
	budget := &topology.SearchBudget{Joint: func(assigned map[string][]int) bool {
		verified = search.replay(assigned)
		return verified != nil
	}}
	domains := c.domains()
	for _, domain := range slices.Sorted(maps.Keys(domains)) {
		names := domains[domain]
		slices.Sort(names)
		fits := map[string]topology.DomainFit{}
		for _, name := range names {
			fits[name] = search.capacity(name)
			if search.failure != nil {
				return nil, search.failure
			}
		}
		if _, ok := topology.AssignWithin(names, fits, "", len(pods), budget, search.verify); !ok {
			continue
		}
		// Domains partition nodes. Distinct anchors always differ at member 0,
		// so two emitted placements cannot have the same assignment.
		for _, anchor := range names {
			if !fits[anchor].Admits[0] {
				continue
			}
			if _, ok := topology.AssignWithin(names, fits, anchor, len(pods), budget, search.verify); !ok {
				continue
			}
			placement := &fwk.Placement{Name: fmt.Sprintf("hami-plan-%d", len(result.Placements))}
			for _, name := range names {
				if slices.ContainsFunc(pods, func(pod *corev1.Pod) bool { return verified.members[pod.UID].node == name }) {
					placement.Nodes = append(placement.Nodes, c.nodes[name])
				}
			}
			state.PlacementState(placement).Write(planKey, verified)
			result.Placements = append(result.Placements, placement)
		}
	}
	if search.failure != nil {
		return nil, search.failure
	}
	return result, nil
}
