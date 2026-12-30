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
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/monitoring"
)

// Each placement has independent tentative allocations. PodGroup fallback
// is used for group simulations outside placement evaluation.
type sharedState interface {
	Read(fwk.StateKey) (fwk.StateData, error)
	Write(fwk.StateKey, fwk.StateData)
	Delete(fwk.StateKey)
}

func trialState(state fwk.CycleState) (sharedState, error) {
	if !state.IsPodGroupSchedulingCycle() {
		return nil, nil
	}
	if placement := state.GetPlacementCycleState(); placement != nil {
		return placement, nil
	}
	if group := state.GetPodGroupCycleState(); group != nil {
		return group, nil
	}
	return nil, errors.New("missing shared state for HAMi group simulation")
}

// Reserve and Unreserve run serially within a placement. Publish a fresh
// map per change so concurrent node filters can read a consistent view.
type tentative map[k8stypes.UID]*cache.Record

func (t tentative) Clone() fwk.StateData { return t }

const trialKey fwk.StateKey = Name + "/trial"

func trialRecords(shared sharedState) (tentative, error) {
	if shared == nil {
		return nil, nil
	}
	value, err := shared.Read(trialKey)
	if errors.Is(err, fwk.ErrNotFound) {
		return tentative{}, nil
	}
	if err != nil {
		return nil, err
	}
	records, ok := value.(tentative)
	if !ok {
		return nil, fmt.Errorf("unexpected tentative allocation type %T", value)
	}
	return records, nil
}

func (p *Plugin) Reserve(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, node string) *fwk.Status {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return fwk.AsStatus(err)
	}
	if r.attempt == "" {
		return nil
	}
	c, err := r.candidate(node)
	if err != nil {
		return fwk.AsStatus(err)
	}
	shared, err := trialState(state)
	if err != nil {
		return fwk.AsStatus(err)
	}
	_, span := startSpan(ctx, pod, "reserve", shared != nil)
	defer span.End()
	record := cache.NewRecord(pod, node, r.attempt, c.devices)
	if shared != nil {
		records, err := trialRecords(shared)
		if err != nil {
			return fwk.AsStatus(err)
		}
		next := maps.Clone(records)
		next[pod.UID] = record
		shared.Write(trialKey, next)
		return nil
	}
	// A real Reserve means the scheduler selected a feasible node. Trial
	// reservations (including victim reprieval) must not increase this count.
	p.waiting.forget(pod.UID)
	rev := p.waiting.begin()
	var blockers []waitKey
	defer func() { p.finishCheck(pod, rev, blockers) }()
	kind := monitoring.RequestType(r.requests)
	err = p.allocations.Reserve(record, c.inventory, c.used, c.held)
	if log := klog.FromContext(ctx).V(5); log.Enabled() {
		log.Info("HAMi device reservation", "pod", klog.KObj(pod), "uid", pod.UID, "attempt", r.attempt,
			"node", node, "used", slices.Sorted(maps.Keys(c.used)), "error", err)
	}
	if err != nil {
		if errors.Is(err, cache.ErrQuotaConflict) {
			blockers = append(blockers, waitKey{quota: pod.Namespace})
		}
		if errors.Is(err, cache.ErrConflict) {
			p.outcomes.ObserveAllocationFailure("filter", kind, metrics.FailureReasonNoFit)
			return fwk.NewStatus(fwk.Unschedulable, err.Error())
		}
		p.outcomes.ObserveAllocationFailure("filter", kind, metrics.FailureReasonInternal)
		return fwk.AsStatus(err)
	}
	p.outcomes.ObserveAllocation("filter", kind)
	return fwk.AsStatus(prepare(state, record, c.before.Node))
}

func (p *Plugin) Unreserve(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, node string) {
	r, err := readState[*request](state, requestKey)
	if err != nil || r.attempt == "" {
		return
	}
	shared, err := trialState(state)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Cannot locate trial allocation")
		return
	}
	if shared != nil {
		records, err := trialRecords(shared)
		if err != nil {
			klog.FromContext(ctx).Error(err, "Cannot read trial allocation")
			return
		}
		if current := records[pod.UID]; current != nil && current.Attempt == r.attempt && current.Info.NodeID == node {
			next := maps.Clone(records)
			delete(next, pod.UID)
			if len(next) == 0 {
				shared.Delete(trialKey)
			} else {
				shared.Write(trialKey, next)
			}
		}
		return
	}
	klog.FromContext(ctx).V(5).Info("HAMi device unreserve", "pod", klog.KObj(pod), "uid", pod.UID, "attempt", r.attempt, "node", node)
	if d, err := readState[*delivery](state, deliveryKey); err == nil && d.record.Attempt == r.attempt && d.record.Info.NodeID == node {
		p.rollback(d)
	}
}

func (p *Plugin) PostBind(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, node string) {
	r, err := readState[*request](state, requestKey)
	if err != nil || r.attempt == "" {
		return
	}
	if d, err := readState[*delivery](state, deliveryKey); err == nil {
		d.finish.Do(func() {
			p.outcomes.ObserveAllocation("bind", d.vendor())
			if p.recorder != nil {
				p.recorder.Eventf(pod, nil, corev1.EventTypeNormal, "DeviceAllocation", "Bind", "Assigned %s devices on %s", d.vendor(), node)
			}
			if d.remote != nil {
				d.remote.UnpinReservation(d.record.Info.Pod, true)
			}
		})
	}
	if err := p.allocations.Confirm(pod.UID, node, r.attempt); err != nil {
		klog.FromContext(ctx).Error(err, "Confirming bound device allocation", "pod", klog.KObj(pod))
	}
}
