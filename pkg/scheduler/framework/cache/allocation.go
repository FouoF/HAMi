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
	"errors"
	"fmt"
	"maps"
	"reflect"
	"sync"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

// Record is immutable once published. The allocation ID identifies one
// scheduling attempt across Reserve, PreBind and informer updates.
type Record struct {
	Info      *device.PodInfo
	Attempt   string
	Bound     bool
	Uncertain bool
}

// NewRecord builds a private allocation, including the placement metadata
// needed by the next Filter before PreBind has written any annotations.
func NewRecord(pod *corev1.Pod, node, attempt string, raw device.PodDevices) *Record {
	p := pod.DeepCopy()
	if p.Annotations == nil {
		p.Annotations = make(map[string]string)
	}
	p.Annotations[util.AllocationIDAnnotation] = attempt
	p.Annotations[util.AssignedNodeAnnotations] = node
	delete(p.Annotations, nvidia.MigAllocationsAnnotation)
	if data, ok := nvidia.EncodeMigAllocations(raw[nvidia.NvidiaGPUDevice]); ok {
		p.Annotations[nvidia.MigAllocationsAnnotation] = data
	}
	return &Record{Attempt: attempt, Info: &device.PodInfo{Pod: p, NodeID: node, RawDevices: raw.DeepCopy(), Devices: device.CollapseInitContainerUsage(p, raw)}}
}

// View captures inventory and immutable allocation records together. The
// framework's NodeInfo selects which of these records belong to a trial.
type View struct {
	Reservations []*reservation.Reservation
	Inventory    *device.NodeInfo
	Records      map[k8stypes.UID]*Record
}

type AllocationCache struct {
	moves, awaiting map[k8stypes.UID]*Record
	reservations    map[k8stypes.UID]*reservation.Reservation
	mu              sync.RWMutex
	nodes           map[string]*device.NodeInfo
	byUID           map[k8stypes.UID]*Record
	byNode          map[string]map[k8stypes.UID]*Record
	quota           *device.QuotaManager
}

func New(q *device.QuotaManager) *AllocationCache {
	return &AllocationCache{reservations: make(map[k8stypes.UID]*reservation.Reservation), nodes: make(map[string]*device.NodeInfo), byUID: make(map[k8stypes.UID]*Record), byNode: make(map[string]map[k8stypes.UID]*Record), quota: q}
}

// SetInventory publishes the new inventory and returns the prior immutable snapshot.
func (c *AllocationCache) SetInventory(node *device.NodeInfo) *device.NodeInfo {
	snapshot := &device.NodeInfo{ID: node.ID, Node: node.Node.DeepCopy(), Devices: make(map[string][]device.DeviceInfo, len(node.Devices))}
	for vendor, ds := range node.Devices {
		snapshot.Devices[vendor] = device.DeepCopyDeviceInfos(ds)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.nodes[node.ID]
	if old != nil && reflect.DeepEqual(old.Devices, snapshot.Devices) && sameNode(old.Node, snapshot.Node) {
		return old
	}
	c.nodes[node.ID] = snapshot
	return old
}

func (c *AllocationCache) RemoveInventory(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.nodes, name)
}

func (c *AllocationCache) View(name string) View {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return View{Reservations: c.reservationsLocked(name), Inventory: c.nodes[name], Records: maps.Clone(c.byNode[name])}
}

func (c *AllocationCache) Lookup(uid k8stypes.UID) *Record {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.byUID[uid]
}

func (c *AllocationCache) Quota() *device.QuotaManager { return c.quota }

func (c *AllocationCache) putLocked(r *Record) {
	node, uid := r.Info.NodeID, r.Info.UID
	c.byUID[uid] = r
	if c.byNode[node] == nil {
		c.byNode[node] = make(map[k8stypes.UID]*Record)
	}
	c.byNode[node][uid] = r
}

func (c *AllocationCache) removeLocked(r *Record) {
	node, uid := r.Info.NodeID, r.Info.UID
	delete(c.moves, uid)
	delete(c.awaiting, uid)
	delete(c.byUID, uid)
	delete(c.byNode[node], uid)
	if len(c.byNode[node]) == 0 {
		delete(c.byNode, node)
	}
	c.quota.RmUsage(r.Info.Pod, r.Info.Devices)
}

var ErrConflict = errors.New("device allocation changed")
var ErrQuotaConflict = fmt.Errorf("%w: quota", ErrConflict)

// Reserve revalidates the device layouts selected by Filter. NodeInfo owns
// ordinary Pod membership. An unresolved binding remains protected even
// after the scheduler forgets the assumed Pod.
func (c *AllocationCache) Reserve(r *Record, inventory *device.NodeInfo, used map[k8stypes.UID]*Record, held []*device.PodInfo) error {
	node, uid := r.Info.NodeID, r.Info.UID
	if uid == "" || r.Attempt == "" || node == "" || inventory == nil {
		return errors.New("incomplete device reservation")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodes[node] != inventory || c.refitting(node, r.Info.Namespace) {
		return fmt.Errorf("%w: inventory on %s", ErrConflict, node)
	}
	if existing := c.byUID[uid]; existing != nil {
		if existing == r {
			return nil
		}
		return fmt.Errorf("%w: pod %s already reserved", ErrConflict, uid)
	}
	active := c.reservationsLocked(node)
	var members map[k8stypes.UID]*Record
	if len(active) > 0 {
		members = make(map[k8stypes.UID]*Record, len(used))
	}
	for id, current := range c.byNode[node] {
		expected := used[id]
		if expected == nil {
			// A bound victim can outlive its NodeInfo entry until the Pod
			// informer catches up. Do not release its quota or mutate the cache here.
			if current.Bound && !current.Uncertain {
				continue
			}
			return fmt.Errorf("%w: unresolved binding for pod %s on %s", ErrConflict, id, node)
		}
		if !sameAllocation(expected, current) {
			return fmt.Errorf("%w: pod %s on %s", ErrConflict, id, node)
		}
		if members != nil {
			members[id] = current
		}
	}
	if !reflect.DeepEqual(held, Held(active, r.Info.Pod, members, nil)) {
		return fmt.Errorf("%w: GPU reservations on %s", ErrConflict, node)
	}
	if !c.quota.TryAddUsage(r.Info.Pod, r.Info.Devices) {
		return fmt.Errorf("%w for %s/%s", ErrQuotaConflict, r.Info.Namespace, r.Info.Name)
	}
	c.putLocked(r)
	return nil
}

// An informer update can replace a record without changing the allocation.
func sameAllocation(expected, current *Record) bool {
	return expected == current || (expected.Attempt == current.Attempt &&
		reflect.DeepEqual(expected.Info.RawDevices, current.Info.RawDevices) &&
		reflect.DeepEqual(expected.Info.Devices, current.Info.Devices) &&
		expected.Info.Annotations[nvidia.MigAllocationsAnnotation] == current.Info.Annotations[nvidia.MigAllocationsAnnotation])
}

// Unreserve cannot release a bound pod or a newer attempt.
func (c *AllocationCache) Unreserve(uid k8stypes.UID, node, attempt string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.byUID[uid]
	if r == nil || r.Bound || r.Attempt != attempt || r.Info.NodeID != node {
		return false
	}
	c.removeLocked(r)
	return true
}

func (c *AllocationCache) Confirm(uid k8stypes.UID, node, attempt string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.byUID[uid]
	if r == nil || r.Attempt != attempt || r.Info.NodeID != node {
		return fmt.Errorf("%w: cannot confirm %s on %s", ErrConflict, uid, node)
	}
	if !r.Bound {
		next := *r
		next.Bound = true
		next.Uncertain = false
		c.putLocked(&next)
	}
	return nil
}

// Snapshot returns immutable records and inventory pointers for metrics.
func (c *AllocationCache) Snapshot() (map[string]*device.NodeInfo, []*device.PodInfo) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	pods := make([]*device.PodInfo, 0, len(c.byUID))
	for _, r := range c.byUID {
		pods = append(pods, r.Info)
	}
	return maps.Clone(c.nodes), pods
}

// A device delivery lock changes node annotations during parallel binding.
// That update must not invalidate a sibling's otherwise unchanged plan.
func sameNode(a, b *corev1.Node) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.UID == b.UID && maps.Equal(a.Labels, b.Labels) && a.Annotations[common.DeviceCordonAnnotation] == b.Annotations[common.DeviceCordonAnnotation]
}

// MarkUncertain keeps a charge visible after kube-scheduler forgets its
// assumed Pod. Only the owner of this exact reservation may mark it.
func (c *AllocationCache) MarkUncertain(record *Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byUID[record.Info.UID] != record || record.Bound {
		return
	}
	next := *record
	next.Uncertain = true
	c.putLocked(&next)
}
