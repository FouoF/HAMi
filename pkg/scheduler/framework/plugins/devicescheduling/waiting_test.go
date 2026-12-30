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
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
)

type activations []k8stypes.UID

func (a *activations) Activate(_ klog.Logger, pods map[string]*corev1.Pod) {
	for _, pod := range pods {
		*a = append(*a, pod.UID)
	}
}

func watchPending(t *testing.T, p *Plugin, pods ...*corev1.Pod) (toolscache.Indexer, *activations) {
	t.Helper()
	index := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
	for _, pod := range pods {
		require.NoError(t, index.Add(pod))
	}
	p.pods = corelisters.NewPodLister(index)
	calls := new(activations)
	p.waiting.activator = calls
	return index, calls
}

func TestWakeDuringCheck(t *testing.T) {
	p, _, pod := setup(t)
	pod.Name, pod.Namespace = "job", "train"
	idx, calls := watchPending(t, p, pod)
	key := waitKey{quota: pod.Namespace}
	rev := p.waiting.begin()
	p.wake(key)
	p.finishCheck(pod, rev, []waitKey{key})
	require.Equal(t, activations{pod.UID}, *calls)
	require.Empty(t, p.waiting.changed)
	require.Empty(t, p.waiting.byPod)

	rev = p.waiting.begin()
	p.wake(waitKey{quota: "other"})
	p.finishCheck(pod, rev, []waitKey{key, remoteFleet})
	p.finishCheck(pod, p.waiting.begin(), []waitKey{key})
	require.Len(t, *calls, 1)
	p.wake(remoteFleet)
	p.wake(key)
	require.Len(t, *calls, 2)
	require.Empty(t, p.waiting.byKey)

	p.finishCheck(pod, p.waiting.begin(), []waitKey{key})
	next := pod.DeepCopy()
	next.UID = "replacement"
	require.NoError(t, idx.Update(next))
	p.wake(key)
	require.Len(t, *calls, 2)
	require.Empty(t, p.waiting.byPod)
}

func TestFilterWaitsForMatchingChange(t *testing.T) {
	p, pod := setupNvidia(t)
	pod.Name, pod.Namespace = "job", "train"
	pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": resource.MustParse("4096")}
	other := pod.DeepCopy()
	other.Namespace, other.UID = "other", "other"
	_, calls := watchPending(t, p, pod, other)
	const gpu = nvidia.NvidiaGPUDevice
	card := device.DeviceInfo{ID: "GPU-a", Type: "NVIDIA-A100", DeviceVendor: gpu, Count: 1, Devcore: 100, Devmem: 8192, Health: true, Mode: "hami-core"}
	p.allocations.SetInventory(&device.NodeInfo{ID: "a", Devices: map[string][]device.DeviceInfo{gpu: {card}}})
	n := testNode{name: "a"}
	check := func(job *corev1.Pod, fit bool) {
		t.Helper()
		state := new(cycle)
		_, st := p.PreFilter(t.Context(), state, job, nil)
		require.Nil(t, st)
		st = p.Filter(t.Context(), state, job, n)
		require.Equal(t, fit, st.IsSuccess(), st.Message())
	}
	handlers := p.quotaHandlers()
	q := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "train", UID: "q"}, Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"limits.nvidia.com/gpumem": resource.MustParse("1024")}}}
	handlers.OnAdd(q, true)
	t.Cleanup(func() { p.allocations.Quota().DelQuota(q) })
	check(pod, false)
	check(other, true)
	status := q.DeepCopy()
	status.Status.Used = corev1.ResourceList{"limits.nvidia.com/gpumem": resource.MustParse("100")}
	handlers.OnUpdate(q, status)
	p.wake(waitKey{quota: "other"})
	require.Empty(t, *calls)
	handlers.OnDelete(toolscache.DeletedFinalStateUnknown{Obj: status})
	require.Equal(t, activations{pod.UID}, *calls)
	check(pod, true)

	r := &reservation.Reservation{ObjectMeta: metav1.ObjectMeta{Name: "hold", Namespace: "other", UID: "hold", CreationTimestamp: metav1.Now()}, Spec: reservation.Spec{NodeName: "a", PodUID: "owner", TTLSeconds: 600, Devices: []reservation.Device{{UUID: card.ID, MemoryMiB: 8192, Cores: 100}}}}
	p.allocations.ReplaceReservation("", r)
	check(pod, false)
	p.wake(waitKey{reservation: "unrelated"})
	p.wake(waitKey{quota: "train"})
	require.Len(t, *calls, 1)
	p.replaceReservation(r.UID, nil)
	require.Len(t, *calls, 2)
	check(pod, true)
	require.Empty(t, p.waiting.byKey)
}

// The scheduler has already removed resident from NodeInfo, but HAMi's
// independent Pod handler has not yet removed its namespace charge.
func TestQuotaReleaseAfterStaleFilter(t *testing.T) {
	p, job := setupNvidia(t)
	job.Name, job.Namespace = "job", "release"
	job.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), "nvidia.com/gpumem": resource.MustParse("4096")}
	_, calls := watchPending(t, p, job)
	const gpu = nvidia.NvidiaGPUDevice
	card := device.DeviceInfo{ID: "GPU-a", Type: "NVIDIA-A100", DeviceVendor: gpu, Count: 2, Devcore: 100, Devmem: 8192, Health: true, Mode: "hami-core"}
	p.allocations.SetInventory(&device.NodeInfo{ID: "a", Devices: map[string][]device.DeviceInfo{gpu: {card}}})
	q := &corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: job.Namespace, UID: "limit"}, Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"limits.nvidia.com/gpumem": resource.MustParse("4096")}}}
	p.allocations.Quota().AddQuota(q)
	t.Cleanup(func() { p.allocations.Quota().DelQuota(q) })
	resident := job.DeepCopy()
	resident.Name, resident.UID, resident.Spec.NodeName = "resident", "resident", "a"
	resident.Annotations = map[string]string{nvidia.AllocatedDevicesAnnotation: device.EncodePodSingleDevice(device.PodSingleDevice{{{UUID: card.ID, Type: gpu, Usedmem: 4096}}})}
	require.NoError(t, p.allocations.Observe(resident))
	t.Cleanup(func() { p.allocations.Delete(resident.UID) })
	state := new(cycle)
	_, st := p.PreFilter(t.Context(), state, job, nil)
	require.Nil(t, st)
	n := testNode{name: "a"}
	require.Contains(t, p.Filter(t.Context(), state, job, n).Message(), "ResourceQuotaNotFit")
	require.Empty(t, *calls)
	p.removePod(resident)
	require.Equal(t, activations{job.UID}, *calls)
	require.Nil(t, p.Filter(t.Context(), state, job, n))
}
