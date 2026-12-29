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
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/preemption"

	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/plugins/devicescheduling"
)

const victimsKey fwk.StateKey = devicescheduling.Name + "/initial-victims"

type initialVictims map[k8stypes.UID]*corev1.Pod

func (v initialVictims) Clone() fwk.StateData { return v }

// Kubernetes 1.38 removes all potential victims before running the group's
// PreFilters. Snapshot them at the root before the first member's Reserve
// hides condemned victims from SurvivingVictimsOnNode. Placement generation
// runs first when enabled and sees all nodes at the root of the hierarchy.
func groupVictims(group fwk.PodGroupCycleState, nodes []fwk.NodeInfo) (map[k8stypes.UID]*corev1.Pod, error) {
	for group != nil {
		value, err := group.Read(victimsKey)
		if err == nil {
			victims, ok := value.(initialVictims)
			if !ok {
				return nil, fmt.Errorf("unexpected HAMi victim snapshot %T", value)
			}
			return victims, nil
		}
		if !errors.Is(err, fwk.ErrNotFound) {
			return nil, err
		}
		parent := group.GetParentPlacementCycleState()
		if parent == nil {
			break
		}
		group = parent.GetPodGroupCycleState()
	}
	if group == nil {
		return nil, errors.New("missing root PodGroup state")
	}
	value, err := group.Read(preemption.PodGroupPreemptionStateKey)
	if errors.Is(err, fwk.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	state, ok := value.(*preemption.PodGroupPreemptionState)
	if !ok {
		return nil, fmt.Errorf("unexpected Kubernetes PodGroup preemption state %T", value)
	}
	victims := initialVictims{}
	seen := make(map[fwk.PreemptionVictim]bool)
	for _, node := range nodes {
		for _, victim := range state.SurvivingVictimsOnNode(node.Node().Name) {
			// A group victim can appear on several nodes.
			if seen[victim] {
				continue
			}
			seen[victim] = true
			for _, pi := range victim.Pods() {
				pod := pi.GetPod()
				victims[pod.UID] = pod
			}
		}
	}
	group.Write(victimsKey, victims)
	return victims, nil
}
