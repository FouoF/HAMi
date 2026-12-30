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
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
)

func TestReservationRollbackAndStaleFilter(t *testing.T) {
	store, pod, raw := fixture(t)
	store.SetInventory(&device.NodeInfo{ID: "b"})
	owner := pod.DeepCopy()
	owner.UID = "owner"
	r := &reservation.Reservation{ObjectMeta: metav1.ObjectMeta{UID: "claim", Namespace: "ns", CreationTimestamp: metav1.Now()}, Spec: reservation.Spec{PodUID: owner.UID, NodeName: "a", TTLSeconds: 300, Devices: []reservation.Device{{UUID: "gpu", MemoryMiB: 8}}}}
	store.ReplaceReservation("", r)
	v := store.View("a")
	require.Empty(t, Held(v.Reservations, owner, nil, nil))
	require.Len(t, Held(v.Reservations, pod, nil, nil), 1)
	require.NoError(t, store.Reserve(NewRecord(owner, "b", "trial", raw), store.View("b").Inventory, nil, nil))
	require.Empty(t, store.View("a").Reservations)
	require.True(t, store.Unreserve(owner.UID, "b", "trial"))
	require.ErrorIs(t, store.Reserve(NewRecord(pod, "a", "later", raw), v.Inventory, nil, nil), ErrConflict)
	require.Zero(t, used(store))
	store.ReplaceReservation(r.UID, nil)
	require.NoError(t, store.Reserve(NewRecord(pod, "a", "retry", raw), v.Inventory, nil, nil))
}

func TestTakeoverAfterVictimRemoval(t *testing.T) {
	_, pod, _ := fixture(t)
	gpu := nvidia.NvidiaGPUDevice
	victim := NewRecord(pod, "a", "id", device.PodDevices{gpu: {{{UUID: "gpu", Usedmem: 5, Usedcores: 20}}}})
	active := []*reservation.Reservation{{Spec: reservation.Spec{NodeName: "a", PodUID: "owner", TakesOver: []k8stypes.UID{pod.UID}, Devices: []reservation.Device{{UUID: "gpu", MemoryMiB: 8, Cores: 30}}}}}
	held := Held(active, pod, map[k8stypes.UID]*Record{pod.UID: victim}, nil)
	require.EqualValues(t, 3, held[0].Devices[gpu][0][0].Usedmem)
	require.EqualValues(t, 10, held[0].Devices[gpu][0][0].Usedcores)
	after := Held(active, pod, nil, nil)
	require.EqualValues(t, 8, after[0].Devices[gpu][0][0].Usedmem)
	require.EqualValues(t, 30, after[0].Devices[gpu][0][0].Usedcores)
}

func TestReserveRechecksTakeoverWithFilterMembership(t *testing.T) {
	store, pod, raw := fixture(t)
	inventory := store.View("a").Inventory
	victim := pod.DeepCopy()
	victim.UID, victim.Name = "victim", "victim"
	gpu := nvidia.NvidiaGPUDevice
	record := NewRecord(victim, "a", "old", device.PodDevices{gpu: {{{UUID: "gpu", Type: gpu, Usedmem: 5}}}})
	require.NoError(t, store.Reserve(record, inventory, nil, nil))
	require.NoError(t, store.Confirm(victim.UID, "a", record.Attempt))
	r := &reservation.Reservation{
		ObjectMeta: metav1.ObjectMeta{UID: "claim", Namespace: pod.Namespace, CreationTimestamp: metav1.Now()},
		Spec:       reservation.Spec{NodeName: "a", PodUID: "owner", TTLSeconds: 300, TakesOver: []k8stypes.UID{victim.UID}, Devices: []reservation.Device{{UUID: "gpu", MemoryMiB: 8}}},
	}
	store.ReplaceReservation("", r)
	view := store.View("a")
	stale := Held(view.Reservations, pod, view.Records, nil)
	full := Held(view.Reservations, pod, nil, nil)
	require.EqualValues(t, 3, stale[0].Devices[gpu][0][0].Usedmem)
	require.EqualValues(t, 8, full[0].Devices[gpu][0][0].Usedmem)
	request := NewRecord(pod, "a", "new", raw)
	require.ErrorIs(t, store.Reserve(request, inventory, nil, stale), ErrConflict)
	require.NoError(t, store.Reserve(request, inventory, nil, full))
}
