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
	"k8s.io/apimachinery/pkg/api/resource"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/util"
)

type hostResources struct {
	fwk.Resource
	cpu, memory int64
}

func (r hostResources) GetMilliCPU() int64 { return r.cpu }
func (r hostResources) GetMemory() int64   { return r.memory }

func (testNode) GetAllocatable() fwk.Resource   { return hostResources{} }
func (testNode) GetRequested() fwk.Resource     { return hostResources{} }
func (testNode) GetUsedPorts() fwk.HostPortInfo { return nil }

type placementNode struct {
	testNode
	labels map[string]string
	taints []corev1.Taint
	used   fwk.HostPortInfo
}

func (n placementNode) Node() *corev1.Node {
	node := n.testNode.Node()
	node.Labels = n.labels
	node.Spec.Taints = n.taints
	return node
}

func (n placementNode) GetAllocatable() fwk.Resource   { return hostResources{cpu: 2000, memory: 2048} }
func (n placementNode) GetRequested() fwk.Resource     { return hostResources{cpu: 500, memory: 512} }
func (n placementNode) GetUsedPorts() fwk.HostPortInfo { return n.used }

func TestPlacementHostConstraints(t *testing.T) {
	for _, tc := range []string{"selector", "affinity", "taint", "cpu", "memory", "port", "sidecar", "resident port"} {
		t.Run(tc, func(t *testing.T) {
			p, _, first := setup(t)
			first.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "2"}
			a := placementNode{testNode: testNode{name: "a"}, used: fwk.HostPortInfo{}}
			b := placementNode{testNode: testNode{name: "b"}, labels: map[string]string{"network": "rdma"}}
			req := corev1.ResourceList{}
			first.Spec.Containers[0].Resources.Requests = req
			ports := []corev1.ContainerPort{{HostIP: "10.0.0.1", HostPort: 8080, Protocol: corev1.ProtocolTCP}}
			split := false
			switch tc {
			case "selector":
				first.Spec.NodeSelector = b.labels
			case "affinity":
				term := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
					{Key: "network", Operator: corev1.NodeSelectorOpIn, Values: []string{"rdma"}},
				}}
				first.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{term}},
				}}
			case "taint":
				a.taints = []corev1.Taint{{Key: "reserved", Effect: corev1.TaintEffectNoSchedule}}
				b.taints = []corev1.Taint{{Key: "reserved", Effect: corev1.TaintEffectPreferNoSchedule}}
			case "cpu":
				req[corev1.ResourceCPU] = resource.MustParse("800m")
				split = true
			case "memory":
				req[corev1.ResourceMemory] = resource.MustParse("1Ki")
				split = true
			case "port":
				first.Spec.Containers[0].Ports = ports
				split = true
			case "sidecar":
				always := corev1.ContainerRestartPolicyAlways
				first.Spec.InitContainers = []corev1.Container{{Name: "sidecar", RestartPolicy: &always, Ports: ports}}
				split = true
			case "resident port":
				first.Spec.Containers[0].Ports = ports
				a.used.Add("", "TCP", 8080)
			}
			second := first.DeepCopy()
			second.UID = "second"
			if tc == "resident port" {
				second.Spec.Containers[0].Ports[0].HostPort = 8081
				second.Spec.NodeSelector = b.labels
			}
			state := groupState{scopes: map[*fwk.Placement]*placement{}}
			g := group{pods: []*corev1.Pod{first, second}}
			result, st := p.GeneratePlacements(t.Context(), state, g, &fwk.Placement{Nodes: []fwk.NodeInfo{a, b}})
			require.Nil(t, st)
			if split {
				require.Len(t, result.Placements, 2)
				for _, pl := range result.Placements {
					require.Len(t, pl.Nodes, 2)
				}
			} else {
				require.Len(t, result.Placements, 1)
				require.Len(t, result.Placements[0].Nodes, 1)
				require.Equal(t, "b", result.Placements[0].Nodes[0].Node().Name)
			}
			require.Empty(t, b.used)
		})
	}
}

// With the first member pinned to b, the fast matcher puts both remaining
// members on a. Their ports conflict, so verify must trigger backtracking.
func TestPlacementBacktracksOnHostPortConflict(t *testing.T) {
	p, _, first := setup(t)
	first.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "3"}
	second := first.DeepCopy()
	second.UID = "second"
	second.Spec.Containers[0].Ports = []corev1.ContainerPort{{HostPort: 8080}}
	third := second.DeepCopy()
	third.UID = "third"
	state := groupState{scopes: map[*fwk.Placement]*placement{}}
	g := group{pods: []*corev1.Pod{first, second, third}}
	a := placementNode{testNode: testNode{name: "a"}, used: fwk.HostPortInfo{}}
	b := placementNode{testNode: testNode{name: "b"}, used: fwk.HostPortInfo{}}
	result, st := p.GeneratePlacements(t.Context(), state, g, &fwk.Placement{Nodes: []fwk.NodeInfo{a, b}})
	require.Nil(t, st)
	require.Len(t, result.Placements, 2)
	anchors := []string{}
	for _, pl := range result.Placements {
		cycle := &cycle{placement: state.PlacementState(pl)}
		firstPlan, err := placementTarget(cycle, first.UID)
		require.NoError(t, err)
		anchors = append(anchors, firstPlan.node)
		secondPlan, err := placementTarget(cycle, second.UID)
		require.NoError(t, err)
		thirdPlan, err := placementTarget(cycle, third.UID)
		require.NoError(t, err)
		require.NotEqual(t, secondPlan.node, thirdPlan.node)
	}
	require.ElementsMatch(t, []string{"a", "b"}, anchors)
	require.Empty(t, a.used)
	require.Empty(t, b.used)
}
