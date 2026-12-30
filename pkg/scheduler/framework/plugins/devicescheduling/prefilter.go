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
	"slices"
	"sync"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func (p *Plugin) PreFilter(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, nodes []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	target, err := placementTarget(state, pod.UID)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	if !state.IsPodGroupSchedulingCycle() {
		p.waiting.forget(pod.UID)
	}
	// A placeholder can never allocate. In particular, don't wait again
	// for informer sync if that already exhausted the search budget.
	if target != nil && target.reject != "" {
		state.Write(requestKey, &request{target: target})
		return nil, nil
	}
	// Without placement generation this is the first opportunity to
	// snapshot victims. Even a CPU-only first member can condemn victims.
	var removed map[k8stypes.UID]*corev1.Pod
	if state.IsPodGroupSchedulingCycle() {
		var err error
		removed, err = p.groupVictims(state.GetPodGroupCycleState(), nodes)
		if err != nil {
			return nil, fwk.AsStatus(err)
		}
	}
	r, st := p.parseRequest(ctx, pod, nodes)
	if st != nil {
		return nil, st
	}
	if target == nil && needsPlacement(pod) {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "HAMi topology requires native PodGroup placement")
	}
	r.removed = removed
	r.candidates = new(sync.Map)
	r.target = target
	state.Write(requestKey, r)
	if r.attempt == "" && target == nil {
		return nil, fwk.NewStatus(fwk.Skip)
	}
	return nil, nil
}

func (p *Plugin) parseRequest(ctx context.Context, pod *corev1.Pod, nodes []fwk.NodeInfo) (*request, *fwk.Status) {
	requests, err := device.Resourcereqs(pod)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	r := &request{requests: requests}
	if !slices.ContainsFunc(requests, func(req device.ContainerDeviceRequests) bool { return len(req) > 0 }) {
		return r, nil
	}
	if err := util.SchedulerPolicyAnnotationError(pod); err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	r.weights, err = util.GetDeviceScoringWeightsByPod(pod)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	r.policy = policy.ResolveNodeSchedulerPolicy(pod)
	for _, ready := range p.synced {
		select {
		case <-ready:
		case <-ctx.Done():
			return nil, fwk.AsStatus(ctx.Err())
		}
	}
	r.attempt = uuid.NewString()
	r.nominated = p.nominations(ctx, pod, nodes)
	klog.FromContext(ctx).V(5).Info("HAMi device request", "pod", klog.KObj(pod), "uid", pod.UID, "attempt", r.attempt,
		"nominatedNode", pod.Status.NominatedNodeName, "nodesWithNominees", len(r.nominated))
	return r, nil
}
