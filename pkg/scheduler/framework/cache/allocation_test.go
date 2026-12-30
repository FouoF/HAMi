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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

const vendor = "test"
const memory = "test.io/memory"

type backend struct{ device.Devices }

func (backend) GetResourceNames() device.ResourceNames {
	return device.ResourceNames{ResourceMemoryName: memory}
}
func (backend) GenerateResourceRequests(*corev1.Container) (device.ContainerDeviceRequest, error) {
	return device.ContainerDeviceRequest{Type: vendor, Nums: 1}, nil
}

func fixture(t *testing.T) (*AllocationCache, *corev1.Pod, device.PodDevices) {
	old, annotations := device.DevicesMap, device.SupportDevices
	device.DevicesMap = map[string]device.Devices{vendor: backend{}}
	device.SupportDevices = map[string]string{vendor: "test.io/assigned"}
	t.Cleanup(func() { device.DevicesMap, device.SupportDevices = old, annotations })
	q := &device.QuotaManager{Quotas: map[string]*device.DeviceQuota{"ns": {memory: {Limit: 10, LimitSet: true}}}}
	store := New(q)
	store.SetInventory(&device.NodeInfo{ID: "a"})
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "id", Name: "p", Namespace: "ns"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app"}}}}
	return store, pod, device.PodDevices{vendor: {{{Type: vendor, UUID: "gpu", Usedmem: 6}}}}
}

func used(store *AllocationCache) int64 {
	return (*store.Quota().GetResourceQuota()["ns"])[memory].Used
}

func TestReserveOwnership(t *testing.T) {
	store, pod, raw := fixture(t)
	view := store.View("a")
	first := NewRecord(pod, "a", "first", raw)
	require.NoError(t, store.Reserve(first, view.Inventory, nil, nil))
	require.NoError(t, store.Observe(pod))
	require.EqualValues(t, 6, used(store))
	require.True(t, store.Unreserve(pod.UID, "a", "first"))
	second := NewRecord(pod, "a", "second", raw)
	require.NoError(t, store.Reserve(second, view.Inventory, nil, nil))
	require.False(t, store.Unreserve(pod.UID, "a", "first"))
	require.NoError(t, store.Confirm(pod.UID, "a", "second"))
	require.False(t, store.Unreserve(pod.UID, "a", "second"))
	require.EqualValues(t, 6, used(store))
	store.Delete(pod.UID)
	store.Delete(pod.UID)
	require.Zero(t, used(store))
}

func TestRevalidation(t *testing.T) {
	store, pod, raw := fixture(t)
	old := store.View("a")
	store.SetInventory(&device.NodeInfo{ID: "a", Devices: map[string][]device.DeviceInfo{vendor: {{ID: "gpu"}}}})
	require.ErrorIs(t, store.Reserve(NewRecord(pod, "a", "one", raw), old.Inventory, nil, nil), ErrConflict)
	current := store.View("a")
	require.NoError(t, store.Reserve(NewRecord(pod, "a", "two", raw), current.Inventory, nil, nil))
	pod.UID = "new"
	raw[vendor][0][0].Usedmem = 1
	require.ErrorIs(t, store.Reserve(NewRecord(pod, "a", "three", raw), current.Inventory, nil, nil), ErrConflict)
	view := store.View("a")
	raw[vendor][0][0].Usedmem = 5
	require.ErrorIs(t, store.Reserve(NewRecord(pod, "a", "four", raw), view.Inventory, view.Records, nil), ErrConflict)
	require.Nil(t, store.Lookup(pod.UID))
	require.EqualValues(t, 6, used(store))
}

func TestRecoverInitAndRelease(t *testing.T) {
	store, pod, raw := fixture(t)
	pod.Spec.NodeName = "a"
	pod.Spec.InitContainers = []corev1.Container{{Name: "init"}}
	raw[vendor] = append(raw[vendor], device.ContainerDevices{{Type: vendor, UUID: "gpu", Usedmem: 2}})
	require.Error(t, store.Observe(pod))
	pod.Annotations = device.EncodePodDevices(device.SupportDevices, raw)
	require.NoError(t, store.Observe(pod))
	require.EqualValues(t, 6, used(store))
	previous := store.Lookup(pod.UID)
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "init", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}}}
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	require.NoError(t, store.Observe(pod))
	require.EqualValues(t, 2, used(store))
	require.EqualValues(t, 6, previous.Info.Devices[vendor][0][0].Usedmem)
	require.EqualValues(t, 6, store.Lookup(pod.UID).Info.RawDevices[vendor][0][0].Usedmem)
	pod.Annotations[util.AllocationIDAnnotation] = "stale"
	require.ErrorIs(t, store.Observe(pod), ErrConflict)
	pod.Status.Phase = corev1.PodSucceeded
	require.NoError(t, store.Observe(pod))
	require.Nil(t, store.Lookup(pod.UID))
	require.Zero(t, used(store))
}

func TestConcurrentSnapshot(t *testing.T) {
	store, pod, raw := fixture(t)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 100 {
				v := store.View("a")
				if r := v.Records[pod.UID]; r != nil && r.Info.Devices[vendor][0][0].Usedmem != 6 {
					t.Error("inconsistent usage")
				}
			}
		})
	}
	for range 100 {
		require.NoError(t, store.Reserve(NewRecord(pod, "a", "one", raw), store.View("a").Inventory, nil, nil))
		store.Unreserve(pod.UID, "a", "one")
	}
	wg.Wait()
}

func TestTrialQuotaDoesNotDependOnPodIdentity(t *testing.T) {
	store, pod, raw := fixture(t)
	q := store.Quota()
	q.AddUsage(pod, raw)
	pending := pod.DeepCopy()
	pending.UID = "pending"
	trial := q.TrialUsage()
	trial.Exclude(pod.DeepCopy())
	trial.Exclude(pod)
	require.True(t, trial.FitQuotaForPod(pending.DeepCopy(), 6, 0, vendor))
	require.False(t, q.FitQuotaForPod(pending, 6, 0, vendor))
	trial.Add(pending, raw)
	require.False(t, trial.FitQuotaForPod(pending.DeepCopy(), 6, 0, vendor))
	require.EqualValues(t, 6, used(store))
}

func TestRefitPublication(t *testing.T) {
	for _, order := range []string{"informer-first", "response-first", "conflict", "delete"} {
		t.Run(order, func(t *testing.T) {
			store, pod, raw := fixture(t)
			pod.Spec.NodeName = "a"
			pod.Annotations = device.EncodePodDevices(device.SupportDevices, raw)
			require.NoError(t, store.Observe(pod))
			v := store.View("a")
			other := pod.DeepCopy()
			other.UID = "second"
			raw[vendor][0][0].UUID = "new"
			moved := pod.DeepCopy()
			moved.Annotations = device.EncodePodDevices(device.SupportDevices, raw)
			next, err := DecodeBound(moved)
			require.NoError(t, err)
			require.NoError(t, store.BeginRefit(v, next, nil))
			require.ErrorIs(t, store.BeginRefit(v, next, nil), ErrConflict)
			require.ErrorIs(t, store.Reserve(NewRecord(other, "a", "race", raw), v.Inventory, v.Records, nil), ErrConflict)
			switch order {
			case "conflict":
				store.FinishRefit(next, false)
				require.Same(t, v.Records[pod.UID], store.Lookup(pod.UID))
				return
			case "delete":
				store.Delete(pod.UID)
				store.FinishRefit(next, true)
				require.Nil(t, store.Lookup(pod.UID))
				require.Zero(t, used(store))
				return
			case "informer-first":
				require.NoError(t, store.Observe(moved))
				store.FinishRefit(next, true)
			case "response-first":
				store.FinishRefit(next, true)
				require.NoError(t, store.Observe(pod))
				require.Same(t, next, store.Lookup(pod.UID))
				require.NoError(t, store.Observe(moved))
			}
			require.Empty(t, store.moves)
			require.Empty(t, store.awaiting)
			require.EqualValues(t, 6, used(store))
			require.Equal(t, "new", store.Lookup(pod.UID).Info.RawDevices[vendor][0][0].UUID)
			require.ErrorIs(t, store.Reserve(NewRecord(other, "a", "late", raw), v.Inventory, v.Records, nil), ErrConflict)
		})
	}
}

func TestReserveProtectsUnresolvedBindingAndPreservesQuota(t *testing.T) {
	store, previous, raw := fixture(t)
	inventory := store.View("a").Inventory
	first := NewRecord(previous, "a", "first", raw)
	require.NoError(t, store.Reserve(first, inventory, nil, nil))
	next := previous.DeepCopy()
	next.UID, next.Name = "next", "next"
	request := NewRecord(next, "a", "next", raw)
	// No Pod in NodeInfo. An ambiguous bind still owns the device.
	store.MarkUncertain(first)
	require.ErrorIs(t, store.Reserve(request, inventory, nil, nil), ErrConflict)
	require.True(t, store.Lookup(previous.UID).Uncertain)
	require.EqualValues(t, 6, used(store))
	// A confirmed allocation absent from NodeInfo no longer blocks the
	// device check. Its namespace charge remains until informer cleanup.
	require.NoError(t, store.Confirm(previous.UID, "a", first.Attempt))
	require.ErrorIs(t, store.Reserve(request, inventory, nil, nil), ErrQuotaConflict)
	require.EqualValues(t, 6, used(store))
	require.True(t, store.Delete(previous.UID))
	require.NoError(t, store.Reserve(request, inventory, nil, nil))
	require.EqualValues(t, 6, used(store))
}
