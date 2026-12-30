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
	"fmt"
	"reflect"
	"slices"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func terminal(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

// DecodeBound validates all requested containers. A missing layout must
// never turn an occupied card into a free one during scheduler recovery.
func DecodeBound(p *corev1.Pod) (*Record, error) {
	if terminal(p) {
		return nil, nil
	}
	raw, err := device.DecodePodDevices(device.SupportDevices, p.Annotations)
	if err != nil {
		return nil, fmt.Errorf("pod %s allocation: %w", p.UID, err)
	}
	requests, err := device.Resourcereqs(p)
	if err != nil {
		return nil, err
	}
	device.AlignLegacyInitSlots(p, raw)
	for idx, container := range requests {
		for vendor, req := range container {
			if idx >= len(raw[vendor]) || int64(len(raw[vendor][idx])) < req.Nums {
				return nil, fmt.Errorf("pod %s missing allocation for container %d vendor %s", p.UID, idx, vendor)
			}
		}
	}
	if len(raw) == 0 {
		return nil, nil
	}
	if p.Spec.NodeName == "" {
		return nil, fmt.Errorf("pod %s has no confirmed node", p.UID)
	}
	if n := p.Annotations[util.AssignedNodeAnnotations]; n != "" && n != p.Spec.NodeName {
		return nil, fmt.Errorf("pod %s assigned to %s but bound to %s", p.UID, n, p.Spec.NodeName)
	}
	if encoded := p.Annotations[nvidia.MigAllocationsAnnotation]; encoded != "" {
		if _, err := nvidia.DecodeMigAllocations(encoded); err != nil {
			return nil, fmt.Errorf("pod %s device placement: %w", p.UID, err)
		}
	}
	info := &device.PodInfo{Pod: p.DeepCopy(), NodeID: p.Spec.NodeName, RawDevices: raw}
	info.Devices = effective(p, raw)
	return &Record{Info: info, Bound: true, Attempt: p.Annotations[util.AllocationIDAnnotation]}, nil
}

func effective(p *corev1.Pod, raw device.PodDevices) device.PodDevices {
	if !util.AllNonSidecarInitContainersSucceeded(p) {
		return device.CollapseInitContainerUsage(p, raw)
	}
	live := make(device.PodDevices, len(raw))
	for vendor, rows := range raw {
		live[vendor] = slices.Clone(rows)
		for i := range p.Spec.InitContainers {
			if i < len(rows) && !util.IsSidecarContainer(&p.Spec.InitContainers[i]) {
				live[vendor][i] = nil
			}
		}
	}
	return device.CollapseInitContainerUsage(p, live)
}

// Observe handles events from a single ordered Pod informer. Unbound
// annotations cannot create, supersede or release a reservation.
func (c *AllocationCache) Observe(p *corev1.Pod) error {
	_, err := c.ObserveChanges(p)
	return err
}

// ObserveChanges reports whether a previous quota charge may have been freed.
func (c *AllocationCache) ObserveChanges(p *corev1.Pod) (bool, error) {
	if terminal(p) {
		return c.Delete(p.UID), nil
	}
	if p.Spec.NodeName == "" {
		return false, nil
	}
	next, err := DecodeBound(p)
	if err != nil {
		return false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var changed bool
	previous := c.byUID[p.UID]
	if next == nil {
		if previous != nil {
			return false, fmt.Errorf("bound pod %s lost its allocation", p.UID)
		}
		return false, nil
	}
	if previous == nil {
		c.quota.AddUsage(p, next.Info.Devices)
	} else {
		if previous.Info.NodeID != next.Info.NodeID || previous.Attempt != next.Attempt {
			return false, fmt.Errorf("%w: observed inconsistent binding for %s", ErrConflict, p.UID)
		}
		if move := c.moves[p.UID]; move != nil && reflect.DeepEqual(move.Info.RawDevices, next.Info.RawDevices) {
			delete(c.moves, p.UID)
			delete(c.awaiting, p.UID)
		} else if expected := c.awaiting[p.UID]; expected != nil {
			if !reflect.DeepEqual(expected.Info.RawDevices, next.Info.RawDevices) {
				return false, nil
			}
			delete(c.awaiting, p.UID)
		}
		if !previous.Bound && !reflect.DeepEqual(previous.Info.Devices, next.Info.Devices) && !util.AllNonSidecarInitContainersSucceeded(p) {
			return false, fmt.Errorf("%w: bound layout differs from reserved devices for %s", ErrConflict, p.UID)
		}
		if reflect.DeepEqual(previous.Info.Devices, next.Info.Devices) {
			changed = c.quota.RefreshPodScopes(p)
		} else {
			changed = true
			c.quota.ReplaceUsage(p, previous.Info.Devices, next.Info.Devices)
		}
	}
	c.putLocked(next)
	return changed, nil
}

// Delete is for final deletion or a terminal phase. A deletion timestamp
// by itself still represents a running device consumer.
func (c *AllocationCache) Delete(uid k8stypes.UID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r := c.byUID[uid]; r != nil {
		c.removeLocked(r)
		return true
	}
	return false
}
