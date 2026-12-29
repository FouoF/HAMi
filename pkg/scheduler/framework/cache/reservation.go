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

package cache

import (
	"cmp"
	"slices"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
)

// ReplaceReservation publishes an immutable informer object. A replacement
// with a new UID also retires the previous incarnation of the same name.
func (c *AllocationCache) ReplaceReservation(old k8stypes.UID, next *reservation.Reservation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.reservations, old)
	if next != nil && next.Status.Phase != reservation.Released {
		c.reservations[next.UID] = next
	}
}

func (c *AllocationCache) reservationsLocked(node string) []*reservation.Reservation {
	var active []*reservation.Reservation
	for _, r := range c.reservations {
		if node != "" {
			if r.Spec.NodeName != node || r.Expired() || r.SelectorError() != nil {
				continue
			}
			// A UID owner can consume a reservation on a different node.
			if owner := c.byUID[r.Spec.PodUID]; owner != nil && owner.Info.NodeID != node && r.Owns(owner.Info.Pod) {
				continue
			}
		}
		active = append(active, r)
	}
	slices.SortFunc(active, func(a, b *reservation.Reservation) int {
		return cmp.Or(cmp.Compare(b.Status.Phase, a.Status.Phase), a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.UID, b.UID))
	})
	return active
}

func (c *AllocationCache) Reservations() []*reservation.Reservation {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.reservationsLocked("")
}

// Held computes only the residual shares against the trial membership.
// Removed victims no longer offset takesOver. A nominee consumes a claim
// only if the reservation covers the entire simulated allocation.
func Held(active []*reservation.Reservation, pod *corev1.Pod, used map[k8stypes.UID]*Record, nominees []*device.PodInfo) []*device.PodInfo {
	if len(active) == 0 {
		return nil
	}
	pods := make([]*device.PodInfo, 0, len(used))
	for _, r := range used {
		pods = append(pods, r.Info)
	}
	var claims []reservation.Claim
	for _, r := range active {
		if r.Owns(pod) || r.Consumed(pods) || slices.ContainsFunc(nominees, func(n *device.PodInfo) bool { return r.Covers(n.Pod, n.NodeID, n.Devices) }) {
			continue
		}
		claims = append(claims, r.Claim())
	}
	if len(claims) == 0 {
		return nil
	}
	return reservation.Entries(claims, pods)
}
