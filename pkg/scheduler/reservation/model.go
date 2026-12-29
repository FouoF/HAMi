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

package reservation

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
)

const (
	// Held says that every Filter counts the reservation.
	Held = "Held"
	// Released is final, the reservation holds nothing any more.
	Released = "Released"
)

var Resource = schema.GroupVersionResource{Group: "hami.io", Version: "v1alpha1", Resource: "gpureservations"}

// Reservation holds shares of GPUs back for one pod of its namespace.
type Reservation struct {
	metav1.ObjectMeta `json:"metadata"`
	Spec              Spec   `json:"spec"`
	Status            Status `json:"status"`
}

type Spec struct {
	NodeName string   `json:"nodeName"`
	Devices  []Device `json:"devices"`
	// Exactly one of PodUID and PodSelector names the owner. The selector is
	// for a pod that does not exist yet, so it ignores older pods.
	PodUID      k8stypes.UID          `json:"podUID"`
	PodSelector *metav1.LabelSelector `json:"podSelector"`
	// TakesOver are running pods whose share passes to the reservation when
	// they end. Until then its memory and cores are not counted twice. The
	// slot is, a reservation always has its own.
	TakesOver  []k8stypes.UID `json:"takesOver"`
	TTLSeconds int64          `json:"ttlSeconds"`
}

// Device is a share of one NVIDIA GPU that is not in MIG or MPS mode.
type Device struct {
	UUID      string `json:"uuid"`
	MemoryMiB int64  `json:"memoryMiB"`
	Cores     int64  `json:"cores"`
}

type Status struct {
	Phase   string `json:"phase"`
	Message string `json:"message"`
}

// owns reports whether the reservation is for pod.
func (r *Reservation) Owns(pod *corev1.Pod) bool {
	if pod.Namespace != r.Namespace {
		return false
	}
	if r.Spec.PodUID != "" {
		return pod.UID == r.Spec.PodUID
	}
	selector, err := metav1.LabelSelectorAsSelector(r.Spec.PodSelector)
	return err == nil && !selector.Empty() && selector.Matches(labels.Set(pod.Labels)) &&
		!pod.CreationTimestamp.Before(&r.CreationTimestamp)
}

// selectorError returns why the podSelector cannot select any pod, or nil.
// Such a reservation has no owner, so it holds nothing back.
func (r *Reservation) SelectorError() error {
	if r.Spec.PodUID != "" || r.Spec.PodSelector == nil {
		return nil
	}
	selector, err := metav1.LabelSelectorAsSelector(r.Spec.PodSelector)
	if err == nil && selector.Empty() {
		return errors.New("it is empty")
	}
	return err
}

// usesReservedDevices reports whether a pod on node with devices uses any of
// the reservation's devices.
func (r *Reservation) UsesReservedDevices(node string, devices device.PodDevices) bool {
	if r.Spec.NodeName != node {
		return false
	}
	for _, containers := range devices {
		for _, used := range slices.Concat(containers...) {
			if slices.ContainsFunc(r.Spec.Devices, func(d Device) bool { return d.UUID == used.UUID }) {
				return true
			}
		}
	}
	return false
}

// consumedBy reports whether pod running on node with devices has taken this
// reservation. For podUID reservations, any device allocation for that pod
// consumes it; for podSelector reservations, it must use a reserved device.
func (r *Reservation) ConsumedBy(pod *corev1.Pod, node string, devices device.PodDevices) bool {
	if !r.Owns(pod) {
		return false
	}
	if r.Spec.PodUID != "" {
		return true
	}
	return r.UsesReservedDevices(node, devices)
}

// consumed reports whether an owner has taken the reservation, its devices then
// count instead.
func (r *Reservation) Consumed(podsInfo []*device.PodInfo) bool {
	return slices.ContainsFunc(podsInfo, func(pi *device.PodInfo) bool {
		return r.ConsumedBy(pi.Pod, pi.NodeID, pi.Devices)
	})
}

func (r *Reservation) Expired() bool {
	return time.Since(r.CreationTimestamp.Time) >= time.Duration(r.Spec.TTLSeconds)*time.Second
}

// Claim is what a reservation, or its owner in place of it, takes of a node
// once the pods in TakesOver have ended.
type Claim struct {
	*device.PodInfo
	TakesOver []k8stypes.UID
}

func (r *Reservation) Claim() Claim {
	var held device.ContainerDevices
	for _, d := range r.Spec.Devices {
		held = append(held, device.ContainerDevice{
			UUID: d.UUID, Type: nvidia.NvidiaGPUDevice, Usedmem: d.MemoryMiB, Usedcores: d.Cores,
		})
	}
	return Claim{&device.PodInfo{
		Pod:    &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: r.Namespace, Name: r.Name, UID: r.UID}},
		NodeID: r.Spec.NodeName, Devices: device.PodDevices{nvidia.NvidiaGPUDevice: {held}},
	}, r.Spec.TakesOver}
}

// Entries returns a pod cache entry for each claim, less what the pods it
// takes over still use of its devices. Claims on the same pod share that once.
func Entries(claims []Claim, podsInfo []*device.PodInfo) []*device.PodInfo {
	type share struct {
		pod k8stypes.UID
		gpu string
	}
	passed := map[share]Device{}
	entries := make([]*device.PodInfo, 0, len(claims))
	for _, claim := range claims {
		devices := claim.Devices.DeepCopy()
		for _, held := range devices[nvidia.NvidiaGPUDevice] {
			for i := range held {
				for _, pi := range podsInfo {
					if pi.NodeID != claim.NodeID || !slices.Contains(claim.TakesOver, pi.UID) {
						continue
					}
					key := share{pi.UID, held[i].UUID}
					var memory, cores int64
					for _, used := range slices.Concat(pi.Devices[nvidia.NvidiaGPUDevice]...) {
						if used.UUID == held[i].UUID {
							memory, cores = memory+used.Usedmem, cores+used.Usedcores
						}
					}
					before := passed[key]
					memory = min(memory-before.MemoryMiB, held[i].Usedmem)
					cores = min(cores-before.Cores, held[i].Usedcores)
					held[i].Usedmem, held[i].Usedcores = held[i].Usedmem-memory, held[i].Usedcores-cores
					passed[key] = Device{MemoryMiB: before.MemoryMiB + memory, Cores: before.Cores + cores}
				}
			}
		}
		entries = append(entries, &device.PodInfo{Pod: claim.Pod, NodeID: claim.NodeID, Devices: devices, RawDevices: devices})
	}
	return entries
}

// covers reports whether the reservation holds all of the devices that pod gets
// on node by a preemption plan. It holds one slot of each GPU.
func (r *Reservation) Covers(pod *corev1.Pod, node string, devices device.PodDevices) bool {
	if r.Spec.NodeName != node || !r.Owns(pod) {
		return false
	}
	left := map[string]Device{}
	for _, d := range r.Spec.Devices {
		left[d.UUID] = d
	}
	for _, containers := range devices {
		for _, used := range slices.Concat(containers...) {
			d, ok := left[used.UUID]
			if !ok || used.Slots > 1 || used.Usedmem > d.MemoryMiB || used.Usedcores > d.Cores {
				return false
			}
			delete(left, used.UUID)
		}
	}
	return true
}

func (r *Reservation) Misfit(node *allocator.NodeUsage, cordoned map[string]struct{}) string {
	for _, want := range r.Spec.Devices {
		i := slices.IndexFunc(node.Devices.DeviceLists, func(d *policy.DeviceListsScore) bool {
			return allocator.MatchesDevice(d.Device, nvidia.NvidiaGPUDevice, want.UUID)
		})
		if i < 0 {
			return fmt.Sprintf("node %s has no NVIDIA GPU %s", r.Spec.NodeName, want.UUID)
		}
		d := node.Devices.DeviceLists[i].Device
		_, isCordoned := cordoned[want.UUID]
		switch {
		case d.Mode == nvidia.MigMode, d.Mode == nvidia.MpsMode:
			// Both need more than memory and cores to tell who fits.
			return fmt.Sprintf("GPU %s is in %s mode", want.UUID, d.Mode)
		case nvidia.UsesMPSV3Compute(d):
			// So does mps-v3: the pods next to the reservation are also matched
			// by compute strategy and SM partition, and it has neither.
			return fmt.Sprintf("GPU %s is in %s mode", want.UUID, nvidia.CgroupComputeMPSV3)
		case !d.Health:
			return fmt.Sprintf("GPU %s is not healthy", want.UUID)
		case isCordoned:
			return fmt.Sprintf("GPU %s is cordoned", want.UUID)
		case d.Usedmem > d.Totalmem, d.Used > d.Count, d.Usedcores > d.Totalcore,
			// As in Fit, all cores means no other pod on the GPU.
			want.Cores == d.Totalcore && d.Used > 1,
			want.Cores == 0 && d.Usedcores == d.Totalcore:
			return fmt.Sprintf("GPU %s has no room", want.UUID)
		}
	}
	return ""
}

const MaxTTL = time.Hour

// DeletedOwners remembers the UIDs of deleted pods for as long as a
// reservation can live. A podUID reservation names a pod that already exists,
// so once that pod is deleted nothing can use the reservation any more.
type DeletedOwners struct {
	mu   sync.Mutex
	uids map[k8stypes.UID]time.Time
}

func (d *DeletedOwners) Add(uid k8stypes.UID, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.uids == nil {
		d.uids = make(map[k8stypes.UID]time.Time)
	}
	d.uids[uid] = now
}

// prune forgets the deletions older than the longest reservation.
func (d *DeletedOwners) Prune(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for u, at := range d.uids {
		if now.Sub(at) > MaxTTL {
			delete(d.uids, u)
		}
	}
}

func (d *DeletedOwners) Has(uid k8stypes.UID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.uids[uid]
	return ok
}
