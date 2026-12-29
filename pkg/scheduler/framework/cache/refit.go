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
	"maps"
	"reflect"

	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
)

// Block conflicting commits until the API outcome is known. A move can
// change peak quota consumption across init/app phases in the same namespace.
func (c *AllocationCache) refitting(node, namespace string) bool {
	for _, r := range c.moves {
		if r.Info.NodeID == node || r.Info.Namespace == namespace {
			return true
		}
	}
	return false
}

func (c *AllocationCache) BeginRefit(view View, next *Record, held []*device.PodInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	node, uid := next.Info.NodeID, next.Info.UID
	old := c.byUID[uid]
	if old == nil || !old.Bound || old.Attempt != next.Attempt || old.Info.NodeID != node ||
		c.refitting(node, next.Info.Namespace) || view.Inventory != c.nodes[node] || !maps.Equal(view.Records, c.byNode[node]) ||
		!reflect.DeepEqual(held, Held(c.reservationsLocked(node), next.Info.Pod, view.Records, nil)) {
		return fmt.Errorf("%w: stale refit for %s", ErrConflict, uid)
	}
	q := c.quota.TrialUsage()
	q.Exclude(old.Info.Pod)
	for vendor, rows := range next.Info.Devices {
		var mem, cores int64
		for _, row := range rows {
			for _, d := range row {
				mem += d.Usedmem
				cores += d.Usedcores
			}
		}
		if !q.FitQuotaForPod(next.Info.Pod, mem, cores, vendor) {
			return fmt.Errorf("%w: refit exceeds %s quota", ErrConflict, vendor)
		}
	}
	if c.moves == nil {
		c.moves = make(map[k8stypes.UID]*Record)
	}
	c.moves[uid] = next
	return nil
}

// FinishRefit publishes a confirmed write unless the ordered informer has
// already observed it. Skip older layouts until it reaches this write.
func (c *AllocationCache) FinishRefit(next *Record, committed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	uid := next.Info.UID
	if c.moves[uid] != next {
		return
	}
	delete(c.moves, uid)
	if !committed {
		return
	}
	old := c.byUID[uid]
	c.quota.ReplaceUsage(next.Info.Pod, old.Info.Devices, next.Info.Devices)
	c.putLocked(next)
	if c.awaiting == nil {
		c.awaiting = make(map[k8stypes.UID]*Record)
	}
	c.awaiting[uid] = next
}
