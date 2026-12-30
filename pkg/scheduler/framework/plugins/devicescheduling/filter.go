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
	"reflect"
	"slices"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/awsneuron"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
)

func (p *Plugin) Filter(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, node fwk.NodeInfo) *fwk.Status {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return fwk.AsStatus(err)
	}
	if r.target != nil && r.target.reject != "" {
		return fwk.NewStatus(fwk.Unschedulable, r.target.reject)
	}
	name := node.Node().Name
	if r.target != nil && r.target.node != name {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "node outside HAMi placement")
	}
	if r.attempt == "" {
		return nil
	}
	r.candidates.Delete(name)
	shared, err := trialState(state)
	if err != nil {
		return fwk.AsStatus(err)
	}
	trials, err := trialRecords(shared)
	if err != nil {
		return fwk.AsStatus(err)
	}

	c, st := p.evaluate(r, pod, node, trials)
	if log := klog.FromContext(ctx).V(5); log.Enabled() {
		log.Info("HAMi device evaluation", "pod", klog.KObj(pod), "uid", pod.UID, "attempt", r.attempt, "node", name,
			"nominatedNode", pod.Status.NominatedNodeName, "nominees", slices.Sorted(maps.Keys(r.nominated[name])),
			"removed", slices.Sorted(maps.Keys(r.removed)), "status", st.Code(), "reason", st.Message())
	}
	if st != nil {
		return st
	}
	if r.target != nil && !reflect.DeepEqual(r.target.devices, c.devices) {
		return fwk.NewStatus(fwk.Unschedulable, "device placement changed")
	}
	r.candidates.Store(name, c)
	return nil
}

// evaluate works on a private device view for both joint search and Filter.
func (p *Plugin) evaluate(r *request, pod *corev1.Pod, node fwk.NodeInfo, trials tentative) (*candidate, *fwk.Status) {
	var err error
	name := node.Node().Name
	if p.recovery.blocked(name, pod) {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "recovering device delivery")
	}
	rev := p.waiting.begin()
	var blockers []waitKey
	defer func() { p.finishCheck(pod, rev, blockers) }()
	view := p.allocations.View(name)
	inventory := view.Inventory
	if inventory == nil {
		blockers = allocationBlockers(pod, r.requests, nil, false)
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, common.NodeUnregistered)
	}
	if inventory.ID != name {
		return nil, fwk.AsStatus(fmt.Errorf("inventory for %q belongs to %q", name, inventory.ID))
	}
	info := *inventory
	info.Node = node.Node()
	usage := allocator.BuildNodeUsage(&info, pod)
	used := make(map[k8stypes.UID]*cache.Record)
	quota := p.allocations.Quota().TrialUsage()
	for _, victim := range r.removed {
		if p.preemption {
			quota.Exclude(victim)
		}
	}
	for uid, t := range trials {
		if !p.preemption || r.removed[uid] == nil {
			quota.Add(t.Info.Pod, t.Info.RawDevices)
		}
	}
	for uid, record := range view.Records {
		if record.Uncertain {
			used[uid] = record
			usage.AddPod(record.Info)
		}
	}
	for _, member := range node.GetPods() {
		existing := member.GetPod()
		if used[existing.UID] != nil {
			continue
		}
		record := trials[existing.UID]
		if record == nil {
			record = view.Records[existing.UID]
		}
		if record == nil {
			if r.nominated[name][existing.UID] != nil {
				continue
			}
			record, err = cache.DecodeBound(existing)
			if err != nil {
				return nil, fwk.NewStatus(fwk.Unschedulable, err.Error())
			}
		}
		if record == nil {
			continue
		}
		if record.Info.NodeID != name || record.Info.UID != existing.UID {
			return nil, fwk.AsStatus(fmt.Errorf("allocation mismatch for pod %s on %s", existing.UID, name))
		}
		used[existing.UID] = record
		usage.AddPod(record.Info)
	}
	for uid, record := range trials {
		if record.Info.NodeID == name && used[uid] == nil && (!p.preemption || r.removed[uid] == nil) {
			used[uid] = record
			usage.AddPod(record.Info)
		}
	}
	if !p.preemption {
		// CPU and memory preemption may remove a device pod from NodeInfo.
		// Its devices remain charged until a real deletion is observed.
		for uid, victim := range r.removed {
			if used[uid] != nil {
				continue
			}
			record := trials[uid]
			if record == nil {
				record = view.Records[uid]
			}
			if record == nil && victim.Spec.NodeName == name {
				record, err = cache.DecodeBound(victim)
				if err != nil {
					return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
				}
			}
			if record != nil && record.Info.NodeID == name {
				used[uid] = record
				usage.AddPod(record.Info)
			}
		}
	}
	held := cache.Held(view.Reservations, pod, used, nil)
	var nominees []*device.PodInfo
	remote := p.remoteUsage(r, trials)
	if keys, st := r.protect(usage, used, quota, view, &nominees, remote); st != nil {
		blockers = keys
		return nil, st
	}
	effectiveHeld := cache.Held(view.Reservations, pod, used, nominees)
	for _, entry := range effectiveHeld {
		usage.AddPod(entry)
	}
	probe := &quotaProbe{HypotheticalUsage: quota}
	plan, reason := allocator.Allocate(usage, &device.SchedulingContext{Pod: pod, NodeInfo: &info, Quota: probe, Remote: remote}, r.requests, r.weights)
	if plan == nil {
		blockers = allocationBlockers(pod, r.requests, effectiveHeld, probe.blocked)
		if !p.preemption {
			return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, reason)
		}
		return nil, fwk.NewStatus(fwk.Unschedulable, reason)
	}
	if cores := allocator.NeuronReservedCores(pod, plan.Devices[awsneuron.AWSNeuronDevice]); cores > 0 && !quota.FitQuotaForPod(pod, 0, cores, awsneuron.AWSNeuronDevice) {
		blockers = append(blockers, waitKey{quota: pod.Namespace})
		return nil, fwk.NewStatus(fwk.Unschedulable, common.ResourceQuotaNotFit)
	}
	return &candidate{held: held, before: usage, inventory: inventory, used: used, devices: plan.Devices}, nil
}
