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
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

// GroupVictims reads the initial removals for the current group simulation.
// The scheduler binary supplies the version-specific reader. Callers share
// its immutable map until an AddPod or RemovePod callback changes membership.
type GroupVictims func(fwk.PodGroupCycleState, []fwk.NodeInfo) (map[k8stypes.UID]*corev1.Pod, error)

type nominations map[k8stypes.UID]*corev1.Pod

func (p *Plugin) nominations(ctx context.Context, pod *corev1.Pod, nodes []fwk.NodeInfo) map[string]nominations {
	if p.nominator == nil {
		return nil
	}
	result := make(map[string]nominations)
	for _, node := range nodes {
		name := node.Node().Name
		p.collectNominations(ctx, pod, name, result)
	}
	return result
}

// Maintain the delta against real allocations for quota, remote shares and
// local devices which must stay charged when device preemption is disabled.
func (p *Plugin) PreFilterExtensions() fwk.PreFilterExtensions { return p }
func (*Plugin) RemovePod(_ context.Context, state fwk.CycleState, _ *corev1.Pod, member fwk.PodInfo, _ fwk.NodeInfo) *fwk.Status {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return fwk.AsStatus(err)
	}
	next := *r
	next.candidates = new(sync.Map)
	next.removed = maps.Clone(r.removed)
	if next.removed == nil {
		next.removed = make(map[k8stypes.UID]*corev1.Pod)
	}
	victim := member.GetPod()
	next.removed[victim.UID] = victim
	state.Write(requestKey, &next)
	return nil
}
func (*Plugin) AddPod(_ context.Context, state fwk.CycleState, _ *corev1.Pod, member fwk.PodInfo, node fwk.NodeInfo) *fwk.Status {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return fwk.AsStatus(err)
	}
	other := member.GetPod()
	next := *r
	next.candidates = new(sync.Map)
	if r.removed[other.UID] != nil {
		next.removed = maps.Clone(r.removed)
		delete(next.removed, other.UID)
	} else if other.Spec.NodeName == "" {
		// Include nominations that arrived after PreFilter in this trial only.
		name := node.Node().Name
		next.nominated = maps.Clone(r.nominated)
		if next.nominated == nil {
			next.nominated = make(map[string]nominations)
		}
		ns := maps.Clone(next.nominated[name])
		if ns == nil {
			ns = make(nominations)
		}
		ns[other.UID] = other
		next.nominated[name] = ns
	}
	state.Write(requestKey, &next)
	return nil
}

func overlaps(a, b device.PodDeviceRequests) bool {
	for _, row := range a {
		for vendor := range row {
			for _, other := range b {
				if _, ok := other[vendor]; ok {
					return true
				}
			}
		}
	}
	return false
}

// Protect nominations in both framework Filter calls, even when the second
// call sees the original NodeInfo without the temporarily added pods.
func (r *request) protect(usage *allocator.NodeUsage, used map[k8stypes.UID]*cache.Record, quota *device.HypotheticalUsage, view cache.View, nominees *[]*device.PodInfo, remote *device.RemoteUsage) ([]waitKey, *fwk.Status) {
	ns := r.nominated[usage.Node.Name]
	ordered := slices.SortedFunc(maps.Values(ns), func(a, b *corev1.Pod) int {
		if result := cmp.Compare(corev1helpers.PodPriority(b), corev1helpers.PodPriority(a)); result != 0 {
			return result
		}
		return cmp.Compare(a.UID, b.UID)
	})
	for _, pod := range ordered {
		if used[pod.UID] != nil || r.removed[pod.UID] != nil {
			continue
		}
		requests, err := device.Resourcereqs(pod)
		if err != nil {
			return nil, fwk.NewStatus(fwk.Unschedulable, err.Error())
		}
		if !overlaps(r.requests, requests) {
			continue
		}
		weights, err := util.GetDeviceScoringWeightsByPod(pod)
		if err != nil {
			return nil, fwk.NewStatus(fwk.Unschedulable, err.Error())
		}
		// Use the nominee's own sorting rules on its private copy.
		trial := usage.CloneUsage()
		held := cache.Held(view.Reservations, pod, used, *nominees)
		for _, entry := range held {
			trial.AddPod(entry)
		}
		trial.Devices.Policy = util.GetGPUSchedulerPolicyByPod(device.GPUSchedulerPolicy, pod)
		trial.Devices.NumaBind = allocator.NumaBindingRequested(pod)
		probe := &quotaProbe{HypotheticalUsage: quota}
		plan, reason := allocator.Allocate(trial, &device.SchedulingContext{Pod: pod, NodeInfo: usage.NodeInfo, Quota: probe, Remote: remote}, requests, weights)
		if plan == nil {
			return allocationBlockers(pod, requests, held, probe.blocked), fwk.NewStatus(fwk.Unschedulable, "nominated pod "+pod.Name+": "+reason)
		}
		reservation := cache.NewRecord(pod, usage.Node.Name, "", plan.Devices)
		usage.AddPod(reservation.Info)
		*nominees = append(*nominees, reservation.Info)
		remote.Added = append(remote.Added, reservation.Info)
		quota.Add(pod, plan.Devices)
	}
	return nil, nil
}

func (p *Plugin) collectNominations(ctx context.Context, pod *corev1.Pod, name string, result map[string]nominations) {
	for _, pi := range p.nominator.NominatedPodsForNode(klog.FromContext(ctx), name) {
		other := pi.GetPod()
		if other.UID == pod.UID || corev1helpers.PodPriority(other) < corev1helpers.PodPriority(pod) {
			continue
		}
		if result[name] == nil {
			result[name] = make(nominations)
		}
		result[name][other.UID] = other
	}
}
