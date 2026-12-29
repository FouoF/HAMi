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

package device

import corev1 "k8s.io/api/core/v1"

// QuotaReader checks a candidate against the caller's real or simulated view.
type QuotaReader interface {
	FitQuotaForPod(pod *corev1.Pod, memory, cores int64, vendor string) bool
}

// SchedulingContext belongs to one container trial. Backends may inspect
// prior selections but must not retain references after Fit returns.
type SchedulingContext struct {
	Pod       *corev1.Pod
	NodeInfo  *NodeInfo
	Allocated *PodDevices
	Quota     QuotaReader
	Remote    *RemoteUsage
	// Refit replaces a row in an existing layout. Normal scheduling appends.
	RefitSlot *int
}

// NewSchedulingContext adapts the extender's live quota and refit state.
func NewSchedulingContext(pod *corev1.Pod, node *NodeInfo, allocated *PodDevices) *SchedulingContext {
	q := GetLocalCache()
	ctx := &SchedulingContext{Pod: pod, NodeInfo: node, Allocated: allocated, Quota: q}
	if slot, ok := q.containerSlotFor(pod); ok {
		ctx.RefitSlot = &slot
	}
	return ctx
}

func (c *SchedulingContext) FitPodQuota(vendor string, tentative ContainerDevices, candidates ...ContainerDevice) bool {
	mem, cores := c.PodQuotaUsage(vendor, tentative, candidates...)
	return c.Quota.FitQuotaForPod(c.Pod, mem, cores, vendor)
}

// RemoteUsage supplies the group and preemption deltas across client nodes.
// The pool reads this view without modifying its bookings.
type RemoteUsage struct {
	Removed []string
	Added   []*PodInfo
}
