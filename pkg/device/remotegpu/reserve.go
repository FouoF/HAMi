/*
Copyright 2025 The HAMi Authors.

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

package remotegpu

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func (p *pool) trialSnapshot(pod *corev1.Pod, trial *device.RemoteUsage, servers []string) (map[string]device.DeviceInfo, map[string]cardUsage, map[string]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cards, usage := p.allocationSnapshotLocked(append([]string{podKey(pod)}, trial.Removed...)...)
	endpoints := map[string]int{}
	for _, a := range trial.Added {
		if a.UID == pod.UID {
			continue
		}
		server, _ := committedAllocation(&a.RawDevices, a.Pod)
		if server == "" {
			continue
		}
		endpoints[server]++
		for id, s := range allocationShares(a.Pod, a.RawDevices[RemoteGPUCommonWord]) {
			u := usage[id]
			p.addShareLocked(&u, id, s)
			usage[id] = u
		}
	}
	full := map[string]bool{}
	for _, server := range servers {
		_, ok := p.freeEndpointLocked(server, endpoints[server])
		full[server] = !ok
	}
	return cards, usage, full
}

// Reserve rechecks the shared fleet and claims both cards and the endpoint
// under one lock. Pin immediately so a long Permit cannot age out a booking.
func (dev *RemoteGPUDevices) Reserve(pod *corev1.Pod, raw device.PodDevices, annotations map[string]string) error {
	key := podKey(pod)
	rows := raw[RemoteGPUCommonWord]
	server, _ := committedAllocation(&raw, pod)
	if key == "" || server == "" {
		return fmt.Errorf("missing remote allocation identity")
	}
	shares := allocationShares(pod, rows)
	mutex := util.PolicyContains(util.GetGPUSchedulerPolicyByPod(device.GPUSchedulerPolicy, pod), util.GPUSchedulerPolicyMutex)
	p := dev.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.binding[key] {
		return fmt.Errorf("remote booking already pinned for %s", key)
	}
	live, usage := p.allocationSnapshotLocked(key)
	for id, s := range shares {
		card, ok := live[id]
		u := usage[id]
		if !ok || !card.Health || serverOf(id) != server || u.foreign || u.whole || u.users > 0 && (s.whole || mutex) || !s.whole && (int64(u.users+s.users) > card.Count || u.mem+s.mem > card.Devmem) {
			return fmt.Errorf("remote card %s no longer available", id)
		}
	}
	ep, ok := p.freeEndpointLocked(server, 0)
	if !ok {
		return fmt.Errorf("no free Lupine endpoint for %s", server)
	}
	encodeAllocation(pod, annotations, rows, ep)
	p.bookSharesLocked(key, podHostname(pod), shares)
	now := time.Now()
	p.heldEndpoints[key] = heldEndpoint{endpoint: ep, at: now}
	p.placements[key] = placement{allocation: annotations[AllocatedAnnos], endpoint: ep, cards: annotations[ServerDevicesAnno], at: now}
	p.binding[key] = true
	return nil
}
