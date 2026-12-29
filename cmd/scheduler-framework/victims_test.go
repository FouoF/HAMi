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

package main

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/preemption"
)

type groupVictim struct {
	fwk.PreemptionVictim
	pods []fwk.PodInfo
}

func (g *groupVictim) Pods() []fwk.PodInfo { return g.pods }

func TestInitialVictimsSurviveCondemnation(t *testing.T) {
	root := framework.NewCycleState()
	var nodes []fwk.NodeInfo
	victim := new(groupVictim)
	for _, name := range []string{"a", "b"} {
		n := framework.NewNodeInfo()
		n.SetNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
		nodes = append(nodes, n)
		pi, err := framework.NewPodInfo(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: k8stypes.UID(name)}, Spec: corev1.PodSpec{NodeName: name}})
		if err != nil {
			t.Fatal(err)
		}
		victim.pods = append(victim.pods, pi)
	}
	if got, err := groupVictims(root, nodes); err != nil || got != nil {
		t.Fatalf("normal scheduling: %v %v", got, err)
	}
	victims := []fwk.PreemptionVictim{victim}
	state := preemption.NewPodGroupPreemptionState(victims)
	state.WriteToPodGroupCycleState(root)
	check := func(group fwk.PodGroupCycleState) {
		t.Helper()
		got, err := groupVictims(group, nodes)
		if err != nil || len(got) != 2 || got["a"] == nil || got["b"] == nil {
			t.Fatalf("initial victims: %v %v", got, err)
		}
	}
	check(root)
	state.AddCondemned(victims)
	if len(state.SurvivingVictimsOnNode("a")) != 0 {
		t.Fatal("expected victim to be condemned")
	}
	check(root)
	placement := framework.NewCycleState()
	placement.SetPodGroupCycleState(root)
	child := framework.NewCycleState()
	child.SetPlacementCycleState(placement)
	check(child)
	root.Delete(preemption.PodGroupPreemptionStateKey)
	check(root)
}
