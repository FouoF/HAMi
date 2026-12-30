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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

type group struct {
	fwk.PodGroupInfo
	pods []*corev1.Pod
}

func (g group) GetAllUnscheduledPods() []*corev1.Pod { return g.pods }
func (g group) GetMinCount() int                     { return len(g.pods) }

type groupState struct {
	fwk.PodGroupCycleState
	scopes map[*fwk.Placement]*placement
}

func (g groupState) PlacementState(pl *fwk.Placement) fwk.PlacementCycleState {
	if g.scopes[pl] == nil {
		g.scopes[pl] = &placement{cycle: &cycle{}}
	}
	return g.scopes[pl]
}

func TestJointPlacements(t *testing.T) {
	p, _, first := setup(t)
	for _, name := range []string{"a", "b"} {
		n := inventory(name)
		n.Devices[vendor][0].Count = 1
		p.allocations.SetInventory(n)
	}
	first.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "2"}
	second := first.DeepCopy()
	second.UID = "other"
	g := group{pods: []*corev1.Pod{first, second}}
	state := groupState{scopes: map[*fwk.Placement]*placement{}}
	parent := &fwk.Placement{Nodes: []fwk.NodeInfo{testNode{name: "a"}, testNode{name: "b"}}}
	result, st := p.GeneratePlacements(t.Context(), state, g, parent)
	require.Nil(t, st)
	require.Len(t, result.Placements, 2)
	anchors := []string{}
	for _, pl := range result.Placements {
		require.Equal(t, parent.Nodes, pl.Nodes)
		cycle := &cycle{placement: state.PlacementState(pl)}
		target, err := placementTarget(cycle, first.UID)
		require.NoError(t, err)
		require.NotNil(t, target)
		anchors = append(anchors, target.node)
		i := slices.IndexFunc(pl.Nodes, func(node fwk.NodeInfo) bool { return node.Node().Name == target.node })
		require.NotEqual(t, -1, i)
		_, st = p.PreFilter(t.Context(), cycle, first, pl.Nodes)
		require.Nil(t, st)
		require.Equal(t, fwk.UnschedulableAndUnresolvable, p.Filter(t.Context(), cycle, first, pl.Nodes[1-i]).Code())
		require.Nil(t, p.Filter(t.Context(), cycle, first, pl.Nodes[i]))
		require.Nil(t, p.Reserve(t.Context(), cycle, first, pl.Nodes[i].Node().Name))
		require.Nil(t, p.allocations.Lookup(first.UID))
	}
	require.ElementsMatch(t, []string{"a", "b"}, anchors)
	first.Annotations[util.TopologyHighestTierAnnotationKey] = "0"
	first.Annotations[util.TopologyModeAnnotationKey] = util.TopologyModeHard
	result, st = p.GeneratePlacements(t.Context(), state, g, parent)
	require.Nil(t, st)
	require.Len(t, result.Placements, 1)
	require.Equal(t, "hami-no-plan", result.Placements[0].Name)
}

func TestHeterogeneousSuperPodPlacement(t *testing.T) {
	p, small := setupNvidia(t)
	small.Annotations = map[string]string{util.NodeSchedulerPolicyAnnotationKey: string(util.NodeSchedulerPolicySuperpod)}
	small.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": resource.MustParse("4096")}
	large := small.DeepCopy()
	large.UID = "large"
	large.Spec.Containers[0].Resources.Limits["nvidia.com/gpumem"] = resource.MustParse("8192")

	const gpu = nvidia.NvidiaGPUDevice
	parent := &fwk.Placement{}
	add := func(name, domain string, memory int64) {
		n := testNode{name: name, labels: map[string]string{util.SuperPodIDLabel: domain}}
		card := device.DeviceInfo{ID: "GPU-" + name, Type: "NVIDIA-A100", DeviceVendor: gpu, Count: 1, Devcore: 100, Devmem: memory, Health: true, Mode: "hami-core"}
		p.allocations.SetInventory(&device.NodeInfo{ID: name, Node: n.Node(), Devices: map[string][]device.DeviceInfo{gpu: {card}}})
		parent.Nodes = append(parent.Nodes, n)
	}
	// Both domains have 12 GiB. Neither can host both members together.
	// In the second domain both members compete for the same card.
	add("a", "fragmented", 6144)
	add("b", "fragmented", 6144)
	add("c", "contended", 10240)
	add("d", "contended", 2048)
	g := group{pods: []*corev1.Pod{small, large}}
	state := groupState{scopes: map[*fwk.Placement]*placement{}}
	result, st := p.GeneratePlacements(t.Context(), state, g, parent)
	require.Nil(t, st)
	require.Len(t, result.Placements, 1)
	rejected := result.Placements[0]
	require.Equal(t, parent.Nodes, rejected.Nodes)
	for _, pod := range g.pods {
		cycle := &cycle{placement: state.PlacementState(rejected)}
		_, st = p.PreFilter(t.Context(), cycle, pod, rejected.Nodes)
		require.Nil(t, st)
		for _, node := range rejected.Nodes {
			st = p.Filter(t.Context(), cycle, pod, node)
			require.Equal(t, fwk.Unschedulable, st.Code())
			require.Equal(t, "no feasible HAMi placement", st.Message())
		}
		require.Nil(t, p.allocations.Lookup(pod.UID))
	}

	add("e", "feasible", 8192)
	add("f", "feasible", 4096)
	state = groupState{scopes: map[*fwk.Placement]*placement{}}
	result, st = p.GeneratePlacements(t.Context(), state, g, parent)
	require.Nil(t, st)
	require.Len(t, result.Placements, 1)
	pl := result.Placements[0]
	require.Len(t, pl.Nodes, 2)
	nodes := make(map[string]fwk.NodeInfo)
	for _, node := range pl.Nodes {
		require.Equal(t, "feasible", node.Node().Labels[util.SuperPodIDLabel])
		nodes[node.Node().Name] = node
	}
	for i, name := range []string{"f", "e"} {
		pod := g.pods[i]
		cycle := &cycle{placement: state.PlacementState(pl)}
		target, err := placementTarget(cycle, pod.UID)
		require.NoError(t, err)
		require.NotNil(t, target)
		require.Equal(t, name, target.node)
		require.Equal(t, "GPU-"+name, target.devices[gpu][0][0].UUID)
		require.Contains(t, nodes, name)
		_, st = p.PreFilter(t.Context(), cycle, pod, pl.Nodes)
		require.Nil(t, st)
		require.Nil(t, p.Filter(t.Context(), cycle, pod, nodes[name]))
		require.Nil(t, p.Reserve(t.Context(), cycle, pod, name))
		require.Nil(t, p.allocations.Lookup(pod.UID))
	}
}
