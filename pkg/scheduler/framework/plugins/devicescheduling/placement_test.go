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
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"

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
	for i, pl := range result.Placements {
		require.Equal(t, parent.Nodes, pl.Nodes)
		cycle := &cycle{placement: state.PlacementState(pl)}
		_, st = p.PreFilter(t.Context(), cycle, first, pl.Nodes)
		require.Nil(t, st)
		require.Equal(t, fwk.UnschedulableAndUnresolvable, p.Filter(t.Context(), cycle, first, pl.Nodes[1-i]).Code())
		require.Nil(t, p.Filter(t.Context(), cycle, first, pl.Nodes[i]))
		require.Nil(t, p.Reserve(t.Context(), cycle, first, pl.Nodes[i].Node().Name))
		require.Nil(t, p.allocations.Lookup(first.UID))
	}
	first.Annotations[util.TopologyHighestTierAnnotationKey] = "0"
	first.Annotations[util.TopologyModeAnnotationKey] = util.TopologyModeHard
	result, st = p.GeneratePlacements(t.Context(), state, g, parent)
	require.Nil(t, st)
	require.Empty(t, result.Placements)
}
