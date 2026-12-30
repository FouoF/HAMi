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
	"math"
	"os"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/topology"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

const planKey fwk.StateKey = Name + "/placement"

type assignment struct {
	reject  string
	node    string
	devices device.PodDevices
}

// Plans are immutable. Trial allocations live under trialKey, separately
// for every placement, including plans with identical node sets.
type jointPlan struct {
	members map[k8stypes.UID]*assignment
	score   float64
}

func (plan *jointPlan) Clone() fwk.StateData { return plan }

func placementTarget(state fwk.CycleState, uid k8stypes.UID) (*assignment, error) {
	scope := state.GetPlacementCycleState()
	if scope == nil {
		return nil, nil
	}
	data, err := scope.Read(planKey)
	if errors.Is(err, fwk.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	plan, ok := data.(*jointPlan)
	if !ok || plan.members[uid] == nil {
		return nil, fmt.Errorf("invalid HAMi placement for %s", uid)
	}
	return plan.members[uid], nil
}

func needsPlacement(pod *corev1.Pod) bool {
	a := pod.Annotations
	return a[util.TopologyGangSizeAnnotationKey] != "" || a[util.TopologyModeAnnotationKey] != "" || a[util.TopologyHighestTierAnnotationKey] != "" || util.PolicyContains(policy.ResolveNodeSchedulerPolicy(pod), util.NodeSchedulerPolicySuperpod)
}

type constraints struct {
	superpod  bool
	rackBoost float64
	highest   int
	tree      *topology.Tree
	placed    []string
	nodes     map[string]fwk.NodeInfo
}

func placementConstraints(group fwk.PodGroupInfo, parent *fwk.Placement, stopped func() bool) (*constraints, error) {
	c := &constraints{highest: -1, nodes: map[string]fwk.NodeInfo{}}
	var nodes []*corev1.Node
	for _, n := range parent.Nodes {
		if stopped() {
			return nil, nil
		}
		nodes = append(nodes, n.Node())
		c.nodes[n.Node().Name] = n
		for _, pi := range n.GetPods() {
			pod := pi.GetPod()
			g := pod.Spec.SchedulingGroup
			if pod.Namespace == group.GetNamespace() && g != nil && g.PodGroupName != nil && *g.PodGroupName == group.GetName() {
				c.placed = append(c.placed, n.Node().Name)
			}
		}
	}
	pods := group.GetAllUnscheduledPods()
	if len(pods)+len(c.placed) != group.GetMinCount() || group.GetMinCount() > 1024 {
		return nil, fmt.Errorf("HAMi requires a fixed PodGroup of at most 1024 members with minCount equal to group size")
	}
	tiers, err := topology.ParseTiers(config.TopologyTierLabels)
	if err != nil {
		return nil, err
	}
	for _, pod := range pods {
		a := pod.Annotations
		if size := a[util.TopologyGangSizeAnnotationKey]; size != "" && size != strconv.Itoa(group.GetMinCount()) {
			return nil, fmt.Errorf("topology gang size differs from minCount")
		}
		c.superpod = c.superpod || util.PolicyContains(policy.ResolveNodeSchedulerPolicy(pod), util.NodeSchedulerPolicySuperpod)
		mode := a[util.TopologyModeAnnotationKey]
		if mode == "" {
			mode = config.TopologyMode
		}
		if mode != util.TopologyModeHard && mode != util.TopologyModeSoft {
			return nil, fmt.Errorf("unknown topology mode %q", mode)
		}
		if raw := a[util.TopologyHighestTierAnnotationKey]; raw != "" {
			tier, err := strconv.Atoi(raw)
			if err != nil || tier < 0 {
				return nil, fmt.Errorf("invalid topology tier %q", raw)
			}
			if tier > 0 && len(tiers) == 0 {
				return nil, fmt.Errorf("topology tier labels required")
			}
			if mode == util.TopologyModeHard && (c.highest < 0 || tier < c.highest) {
				c.highest = tier
			}
		}
	}
	c.rackBoost = float64(util.Weight)
	if raw := os.Getenv("HAMI_SUPERPOD_RACK_BOOST"); raw != "" && c.superpod {
		boost, err := strconv.ParseFloat(raw, 32)
		if err != nil || boost <= 0 || math.IsInf(boost, 0) || math.IsNaN(boost) {
			return nil, fmt.Errorf("invalid HAMI_SUPERPOD_RACK_BOOST %q", raw)
		}
		c.rackBoost = boost
	}
	c.tree = topology.Build(nodes, tiers)
	return c, nil
}

func (c *constraints) domain(name string) (string, bool) {
	key := ""
	if c.superpod {
		key = c.nodes[name].Node().Labels[util.SuperPodIDLabel]
		if key == "" {
			return "", false
		}
	}
	if c.highest >= 0 {
		chain := c.tree.Chain(name)
		for tier := min(c.highest, len(chain)-1); tier >= 0; tier-- {
			if chain[tier] != nil {
				key += "/" + chain[tier].String()
				break
			}
		}
	}
	return key, true
}

func (c *constraints) domains(stopped func() bool) map[string][]string {
	out := map[string][]string{}
	for name := range c.nodes {
		if stopped() {
			return nil
		}
		key, ok := c.domain(name)
		if !ok {
			continue
		}
		if slices.ContainsFunc(c.placed, func(peer string) bool { other, valid := c.domain(peer); return !valid || other != key }) {
			continue
		}
		out[key] = append(out[key], name)
	}
	return out
}

func (c *constraints) bonus(name string, peers []string) float64 {
	score := float64(config.TopologyScoreWeight) * c.tree.Locality(name, peers)
	if c.superpod {
		rack := c.nodes[name].Node().Labels[util.RackIDLabel]
		if rack != "" && slices.ContainsFunc(peers, func(peer string) bool { return c.nodes[peer].Node().Labels[util.RackIDLabel] == rack }) {
			score += c.rackBoost
		}
	}
	return score
}

func (p *Plugin) PlacementScoreExtensions() fwk.PlacementScoreExtensions { return p }

// Spread may return negative raw scores. Normalize only after all feasible
// placements have been scored to preserve their ordering.
func (p *Plugin) NormalizePlacementScore(ctx context.Context, _ fwk.PodGroupCycleState, _ fwk.PodGroupInfo, scores []fwk.PlacementScore) *fwk.Status {
	nodes := make(fwk.NodeScoreList, len(scores))
	for i := range scores {
		nodes[i].Score = scores[i].Score
	}
	if st := p.NormalizeScore(ctx, nil, nil, nodes); st != nil {
		return st
	}
	for i := range scores {
		scores[i].Score = nodes[i].Score
	}
	return nil
}

func (*Plugin) ScorePlacement(_ context.Context, state fwk.PlacementCycleState, _ fwk.PodGroupInfo, placed *fwk.PodGroupAssignments) (int64, *fwk.Status) {
	data, err := state.Read(planKey)
	if errors.Is(err, fwk.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fwk.AsStatus(err)
	}
	plan, ok := data.(*jointPlan)
	if !ok || len(placed.ProposedAssignments) != len(plan.members) {
		return 0, fwk.NewStatus(fwk.Error, "incomplete HAMi placement")
	}
	for _, a := range placed.ProposedAssignments {
		if want := plan.members[a.GetPod().UID]; want == nil || want.node != a.GetNodeName() {
			return 0, fwk.NewStatus(fwk.Error, "assignment differs from HAMi placement")
		}
	}
	raw := math.Round(plan.score * 1e6)
	if math.IsNaN(raw) || math.Abs(raw) >= math.MaxInt64/2 {
		return 0, fwk.NewStatus(fwk.Error, "invalid HAMi placement score")
	}
	return int64(raw), nil
}

// ValidatePlacement prevents a topology request from bypassing native group
// scheduling when a cluster has not enabled the required feature gates.
func ValidatePlacement(pod *corev1.Pod, enabled bool) error {
	if !needsPlacement(pod) {
		return nil
	}
	if !enabled {
		return fmt.Errorf("HAMi topology requires GenericWorkload and TopologyAwareWorkloadScheduling")
	}
	if g := pod.Spec.SchedulingGroup; g == nil || g.PodGroupName == nil || *g.PodGroupName == "" {
		return fmt.Errorf("HAMi topology requires spec.schedulingGroup.podGroupName")
	}
	return nil
}
