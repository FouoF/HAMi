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
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/refit"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func TestRefitRespectsGPUReservation(t *testing.T) {
	p, _, pod := setup(t)
	originalReq, originalSupport, originalHandshake := device.InRequestDevices, device.SupportDevices, util.HandshakeAnnos
	device.InRequestDevices, device.SupportDevices, util.HandshakeAnnos = maps.Clone(originalReq), maps.Clone(originalSupport), maps.Clone(originalHandshake)
	ns, sa := config.DevicePluginNamespace, config.DevicePluginServiceAccount
	config.DevicePluginNamespace, config.DevicePluginServiceAccount = "system", "plugin"
	t.Cleanup(func() {
		device.InRequestDevices, device.SupportDevices, util.HandshakeAnnos = originalReq, originalSupport, originalHandshake
		config.DevicePluginNamespace, config.DevicePluginServiceAccount = ns, sa
	})
	const gpu = nvidia.NvidiaGPUDevice
	device.DevicesMap = map[string]device.Devices{gpu: nvidia.InitNvidiaDevice(nvidia.NvidiaConfig{ResourceCountName: "nvidia.com/gpu", ResourceMemoryName: "nvidia.com/gpumem", ResourceCoreName: "nvidia.com/gpucores", DefaultGPUNum: 1})}
	pod.Name, pod.Namespace, pod.ResourceVersion, pod.Spec.NodeName = "job", "ns", "5", "a"
	pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	raw := device.PodDevices{gpu: {{{UUID: "GPU-0", Type: gpu, Usedmem: 8192}}}}
	pod.Annotations = device.EncodePodDevices(device.SupportDevices, raw)
	maps.Copy(pod.Annotations, device.EncodePodDevices(device.InRequestDevices, raw))
	pod.Annotations[util.AllocationIDAnnotation] = "current"
	card := device.DeviceInfo{ID: "GPU-0", Type: "NVIDIA-A100", DeviceVendor: gpu, Count: 1, Devcore: 100, Devmem: 8192, Health: true, Mode: "hami-core"}
	other := card
	other.ID, other.Index = "GPU-1", 1
	p.allocations.SetInventory(&device.NodeInfo{ID: "a", Node: testNode{name: "a"}.Node(), Devices: map[string][]device.DeviceInfo{gpu: {card, other}}})
	require.NoError(t, p.allocations.Observe(pod))
	t.Cleanup(func() { p.allocations.Delete(pod.UID) })
	cs := fake.NewClientset(pod)
	p.client = cs
	index := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{})
	caller := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "system", Name: "agent", UID: "caller"}, Spec: corev1.PodSpec{NodeName: "a"}}
	require.NoError(t, index.Add(caller))
	p.pods = corelisters.NewPodLister(index)
	cs.PrependReactor("create", "tokenreviews", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, &authenticationv1.TokenReview{Status: authenticationv1.TokenReviewStatus{Authenticated: true, User: authenticationv1.UserInfo{Username: "system:serviceaccount:system:plugin", Extra: map[string]authenticationv1.ExtraValue{refit.BoundPodNameExtraKey: {"agent"}, refit.BoundPodUIDExtraKey: {"caller"}}}}}, nil
	})
	req := device.NumaRefitRequest{PodUID: string(pod.UID), PodNamespace: "ns", PodName: "job", NodeName: "a", ContainerName: "gpu", DeviceType: gpu, AllowedDeviceUUIDs: []string{"GPU-1"}}
	r := &reservation.Reservation{ObjectMeta: metav1.ObjectMeta{UID: "claim", Namespace: "ns", CreationTimestamp: metav1.Now()}, Spec: reservation.Spec{NodeName: "a", PodUID: "owner", TTLSeconds: 300, Devices: []reservation.Device{{UUID: "GPU-1", MemoryMiB: 8192}}}}
	status, err := p.reservationStatus(r, nil, nil)
	require.NoError(t, err)
	require.Equal(t, reservation.Held, status.Phase)
	r.Status = status
	p.allocations.ReplaceReservation("", r)
	require.False(t, p.Refit(t.Context(), req, "").Succeeded)
	response := p.Refit(t.Context(), req, "token")
	require.False(t, response.Succeeded)
	require.Contains(t, response.FailureReason, "no allowed device fits")
	require.Equal(t, "GPU-0", p.allocations.Lookup(pod.UID).Info.RawDevices[gpu][0][0].UUID)
	p.deletedOwners.Add("owner", time.Now())
	status, err = p.reservationStatus(r, nil, nil)
	require.NoError(t, err)
	require.Equal(t, reservation.Released, status.Phase)
	p.allocations.ReplaceReservation(r.UID, nil)
	response = p.Refit(t.Context(), req, "token")
	require.True(t, response.Succeeded, response.FailureReason)
	requireOutcome(t, p, "allocation_failures", "refit", gpu, "no_fit", 1)
	requireOutcome(t, p, "allocations", "refit", gpu, "none", 1)
	require.Equal(t, "GPU-1", p.allocations.Lookup(pod.UID).Info.RawDevices[gpu][0][0].UUID)
	written, err := cs.CoreV1().Pods("ns").Get(t.Context(), "job", metav1.GetOptions{})
	require.NoError(t, err)
	for _, key := range []string{device.InRequestDevices[gpu], device.SupportDevices[gpu]} {
		require.Contains(t, written.Annotations[key], "GPU-1")
	}
}
