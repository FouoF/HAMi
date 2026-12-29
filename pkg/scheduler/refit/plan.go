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

package refit

import (
	"fmt"
	"maps"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

// maxAllowedDeviceUUIDs bounds the allowed set a refit request may carry.
const maxAllowedDeviceUUIDs = 512

func Validate(req device.NumaRefitRequest) error {
	if req.PodUID == "" || req.PodNamespace == "" || req.PodName == "" || req.NodeName == "" {
		return fmt.Errorf("incomplete refit request: pod UID, namespace, name, and node are required")
	}
	if len(req.AllowedDeviceUUIDs) == 0 {
		return fmt.Errorf("refit request carries an empty allowed device set")
	}
	if len(req.AllowedDeviceUUIDs) > maxAllowedDeviceUUIDs {
		return fmt.Errorf("refit request carries %d allowed devices, limit is %d", len(req.AllowedDeviceUUIDs), maxAllowedDeviceUUIDs)
	}
	_, ok := device.GetDevices()[req.DeviceType]
	if !ok {
		return fmt.Errorf("unknown device type %q", req.DeviceType)
	}
	// HAMi's type matching is substring based, so a refit for one type could
	// restrict sibling types whose names contain it. Only the NVIDIA plugin
	// sends refits today; widening this needs exact type identity first.
	if req.DeviceType != nvidia.NvidiaGPUDevice {
		return fmt.Errorf("device type %q is not supported by the NUMA refit yet", req.DeviceType)
	}

	return nil
}

type Plan struct {
	Annotations   map[string]string
	Before, After device.ContainerDevices
	Reason        metrics.SchedulerFailureReason
	Err           error
}

func Build(req device.NumaRefitRequest, pod *corev1.Pod, pi *device.PodInfo, quota device.QuotaReader, usage func() (*allocator.NodeUsage, error)) Plan {
	fail := func(reason metrics.SchedulerFailureReason, format string, args ...any) Plan {
		return Plan{Reason: reason, Err: fmt.Errorf(format, args...)}
	}
	name, ok := containerNameAt(pod, req.ContainerIndex)
	if !ok {
		return fail(metrics.FailureReasonIdentity, "container index %d is outside the pod's containers", req.ContainerIndex)
	}
	if req.ContainerName != "" && name != req.ContainerName {
		return fail(metrics.FailureReasonIdentity, "container index %d is %q, not %q", req.ContainerIndex, name, req.ContainerName)
	}

	// Per-container state comes from the annotations: podManager stores
	// init-collapsed aggregates whose entries do not map to container
	// positions. The refit only applies while this container's allocation is
	// still pending: a blank to-allocate entry means Allocate consumed it.
	toAllocate, err := device.DecodePodDevices(device.InRequestDevices, pod.Annotations)
	if err != nil {
		return fail(metrics.FailureReasonInternal, "cannot decode pending allocation annotation: %v", err)
	}
	allocated, err := device.DecodePodDevices(device.SupportDevices, pod.Annotations)
	if err != nil {
		return fail(metrics.FailureReasonInternal, "cannot decode allocated annotation: %v", err)
	}
	pendingSingle := toAllocate[req.DeviceType]
	allocatedSingle := allocated[req.DeviceType]
	if req.ContainerIndex < 0 || req.ContainerIndex >= len(pendingSingle) || len(pendingSingle[req.ContainerIndex]) == 0 {
		return fail(metrics.FailureReasonLookup, "container %d has no pending %s allocation to refit", req.ContainerIndex, req.DeviceType)
	}
	if req.ContainerIndex >= len(allocatedSingle) || len(allocatedSingle[req.ContainerIndex]) == 0 {
		return fail(metrics.FailureReasonLookup, "container %d has no recorded %s allocation", req.ContainerIndex, req.DeviceType)
	}
	current := allocatedSingle[req.ContainerIndex]

	// req.ContainerIndex is the position in the annotation as written, which
	// the patch below and the refit-write record keep. An annotation written
	// before v2.9.0 has no init container slots, so the accounting checks use
	// an aligned copy and the target's position in it.
	aligned := allocated.DeepCopy()
	device.AlignLegacyInitSlots(pod, aligned)
	alignedIndex := req.ContainerIndex + len(aligned[req.DeviceType]) - len(allocatedSingle)

	allowed := make(map[string]struct{}, len(req.AllowedDeviceUUIDs))
	for _, id := range req.AllowedDeviceUUIDs {
		allowed[id] = struct{}{}
	}
	alreadyAllowed := true
	for _, d := range current {
		if _, ok := allowed[d.UUID]; !ok {
			alreadyAllowed = false
			break
		}
	}
	if alreadyAllowed {
		// Nothing moves, so this is not counted as a refit allocation.
		return Plan{After: current}
	}
	// A fit request carries one memory/core amount for all requested
	// devices, so a reservation with differing per-device amounts (possible
	// with percentage requests on mixed GPUs) cannot be re-fit faithfully:
	// replaying current[0] would rewrite the other devices' accounting.
	for _, d := range current[1:] {
		if d.Usedmem != current[0].Usedmem || d.Usedcores != current[0].Usedcores {
			return fail(metrics.FailureReasonNoFit, "container %d reserves differing amounts per device; the refit does not support heterogeneous reservations", req.ContainerIndex)
		}
	}

	nodeUsage, err := usage()
	if err != nil {
		return fail(metrics.FailureReasonLookup, "%v", err)
	}
	for _, deviceList := range nodeUsage.Devices.DeviceLists {
		if _, ok := allowed[deviceList.Device.ID]; ok && deviceList.Device.Mode == nvidia.MigMode {
			return fail(metrics.FailureReasonNoFit, "allowed device %s is in MIG mode; the NUMA refit does not support MIG", deviceList.Device.ID)
		}
	}
	// The snapshot contains this pod's phase-collapsed reservation. Prepare
	// each allowed candidate so adding the moved container produces the same
	// effective usage as normal scheduling (for example max(init, app), not
	// init+app, for a non-sidecar init container).
	PreparePhaseAwareRefitUsage(nodeUsage, pod, pi.Devices, aligned, req.DeviceType, alignedIndex, current[0].Usedmem, current[0].Usedcores, allowed)

	weights, err := util.GetDeviceScoringWeightsByPod(pod)
	if err != nil {
		return fail(metrics.FailureReasonInternal, "invalid device scoring weights: %v", err)
	}

	// Seed the fit with the pod's aligned container layout (clearing only the
	// container being refitted) so exclusivity, custom filter rules, and
	// FitPodQuota all observe the real init/sidecar/app container positions,
	// and release the pod's quota usage so the namespace quota check does not
	// count the pod against itself.
	devinput := aligned.DeepCopy()
	devinput[req.DeviceType][alignedIndex] = nil
	seeded := len(devinput[req.DeviceType])
	// Preserve the reservation's accounted amounts; only the device moves.
	requests := device.ContainerDeviceRequests{req.DeviceType: {
		Nums:     int64(len(current)),
		Type:     req.DeviceType,
		Memreq:   current[0].Usedmem,
		Coresreq: current[0].Usedcores,
	}}

	sched := &device.SchedulingContext{Pod: pod, NodeInfo: nodeUsage.NodeInfo, Quota: quota, RefitSlot: &alignedIndex}
	fit, reason := FitInRestrictedDevices(nodeUsage, requests, req.DeviceType, req.AllowedDeviceUUIDs, sched, &devinput, weights)
	if !fit {
		return fail(metrics.FailureReasonNoFit, "no allowed device fits: %s", reason)
	}
	selected := devinput[req.DeviceType]
	if len(selected) != seeded+1 || len(selected[seeded]) != len(current) {
		return fail(metrics.FailureReasonInternal, "restricted fit selected %d container sets, want %d with %d devices", len(selected), seeded+1, len(current))
	}
	newDevices := selected[seeded]

	// Defense-in-depth: validate the selected devices at the container
	// positions of the aligned layout before changing annotations or cached
	// accounting (covering backends or test schedulers not using FitPodQuota).
	refitted := append(device.PodSingleDevice{}, aligned[req.DeviceType]...)
	refitted[alignedIndex] = newDevices
	hypothetical := make(device.PodDevices, len(aligned))
	maps.Copy(hypothetical, aligned)
	hypothetical[req.DeviceType] = refitted
	var quotaMem, quotaCores int64
	for _, ctrDevs := range device.CollapseInitContainerUsage(pod, hypothetical)[req.DeviceType] {
		for _, d := range ctrDevs {
			quotaMem += d.Usedmem
			quotaCores += d.Usedcores
		}
	}
	if !quota.FitQuotaForPod(pod, quotaMem, quotaCores, req.DeviceType) {
		return fail(metrics.FailureReasonNoFit, "refit would exceed the %s resource quota in namespace %s", req.DeviceType, pod.Namespace)
	}

	// Patch both annotations by replacing only this container's entry inside
	// the current raw values: entries Allocate already consumed stay blank,
	// the separator layout survives byte for byte, and a scheduler restart
	// rebuilds accounting onto the refitted device.
	pendingValue, err := replaceContainerDeviceEntry(pod.Annotations[device.InRequestDevices[req.DeviceType]], req.ContainerIndex, newDevices)
	if err != nil {
		return fail(metrics.FailureReasonInternal, "cannot rewrite pending allocation annotation: %v", err)
	}
	allocatedValue, err := replaceContainerDeviceEntry(pod.Annotations[device.SupportDevices[req.DeviceType]], req.ContainerIndex, newDevices)
	if err != nil {
		return fail(metrics.FailureReasonInternal, "cannot rewrite allocated annotation: %v", err)
	}
	annotations := map[string]string{
		device.InRequestDevices[req.DeviceType]: pendingValue,
		device.SupportDevices[req.DeviceType]:   allocatedValue,
	}

	return Plan{Annotations: annotations, Before: current, After: newDevices}
}

// replaceContainerDeviceEntry swaps one container's entry inside an encoded
// pod-device annotation value, preserving every other byte, so blanked
// entries and the separator layout survive the round trip unchanged.
func replaceContainerDeviceEntry(annotation string, index int, devices device.ContainerDevices) (string, error) {
	parts := strings.Split(annotation, device.OnePodMultiContainerSplitSymbol)
	if index < 0 || index >= len(parts) || parts[index] == "" {
		return "", fmt.Errorf("annotation has no container entry at index %d", index)
	}
	parts[index] = device.EncodeContainerDevices(devices)
	return strings.Join(parts, device.OnePodMultiContainerSplitSymbol), nil
}

// containerNameAt returns the pod's container name at the PodDevices
// position, counting init containers first.
func containerNameAt(pod *corev1.Pod, index int) (string, bool) {
	if index < 0 {
		return "", false
	}
	if index < len(pod.Spec.InitContainers) {
		return pod.Spec.InitContainers[index].Name, true
	}
	index -= len(pod.Spec.InitContainers)
	if index < len(pod.Spec.Containers) {
		return pod.Spec.Containers[index].Name, true
	}
	return "", false
}

// aggregateDeviceUsage returns one usage total per physical device.
func aggregateDeviceUsage(single device.PodSingleDevice) map[string]device.ContainerDevice {
	usage := make(map[string]device.ContainerDevice)
	for _, containerDevices := range single {
		for _, d := range containerDevices {
			total := usage[d.UUID]
			total.UUID = d.UUID
			total.Type = d.Type
			total.Usedmem += d.Usedmem
			total.Usedcores += d.Usedcores
			total.Slots += max(d.Slots, 1)
			usage[d.UUID] = total
		}
	}
	return usage
}

// effectiveUsageOnCandidate evaluates only one physical device. Init/app
// collapsing is independent per UUID, so filtering the raw rows first avoids
// copying and collapsing the pod's complete allocation for every candidate.
func effectiveUsageOnCandidate(pod *corev1.Pod, withoutMoved device.PodSingleDevice, deviceType string, containerIndex int, movedMemory, movedCores int64, candidateID string) device.ContainerDevice {
	candidateRows := make(device.PodSingleDevice, len(withoutMoved))
	for index, containerDevices := range withoutMoved {
		for _, d := range containerDevices {
			if d.UUID == candidateID {
				candidateRows[index] = append(candidateRows[index], d)
			}
		}
	}
	// Annotation rows are raw container/device allocations and do not encode
	// collapsed Slots. This row therefore represents exactly the one slot that
	// NVIDIA Fit/AddResourceUsage will add after the preload is installed.
	candidateRows[containerIndex] = append(candidateRows[containerIndex], device.ContainerDevice{
		UUID:      candidateID,
		Type:      deviceType,
		Usedmem:   movedMemory,
		Usedcores: movedCores,
	})
	effective := device.CollapseInitContainerUsage(pod, device.PodDevices{deviceType: candidateRows})
	return aggregateDeviceUsage(effective[deviceType])[candidateID]
}

// PreparePhaseAwareRefitUsage replaces this pod's cached contribution with a
// candidate-specific preload. The production refit currently accepts NVIDIA
// only; Nvidia.Fit adds one raw slot plus the requested memory and cores. The
// resulting per-device usage equals the pod's effective init/app usage on that
// candidate. Computing the full hypothetical through the shared collapse
// helpers also preserves native-sidecar ordering.
func PreparePhaseAwareRefitUsage(node *allocator.NodeUsage, pod *corev1.Pod, cached, raw device.PodDevices, deviceType string, containerIndex int, movedMemory, movedCores int64, allowed map[string]struct{}) {
	for _, containerDevices := range cached[deviceType] {
		releaseContainerUsage(node, deviceType, containerDevices)
	}

	withoutMoved := raw.DeepCopy()
	withoutMoved[deviceType][containerIndex] = nil
	withoutUsage := aggregateDeviceUsage(device.CollapseInitContainerUsage(pod, withoutMoved)[deviceType])

	for _, deviceList := range node.Devices.DeviceLists {
		candidate := deviceList.Device
		if !allocator.DeviceTypeMatches(candidate.Type, deviceType) {
			continue
		}
		preload, exists := withoutUsage[candidate.ID]
		_, candidateAllowed := allowed[candidate.ID]
		if candidateAllowed {
			withUsage := effectiveUsageOnCandidate(pod, withoutMoved[deviceType], deviceType, containerIndex, movedMemory, movedCores, candidate.ID)
			preload = device.ContainerDevice{
				UUID:      candidate.ID,
				Type:      deviceType,
				Usedmem:   max(withUsage.Usedmem-movedMemory, 0),
				Usedcores: max(withUsage.Usedcores-movedCores, 0),
				Slots:     max(withUsage.Slots-1, 0),
			}
			exists = preload.Usedmem > 0 || preload.Usedcores > 0 || preload.Slots > 0
		}
		if !exists {
			continue
		}
		candidate.Used += preload.Slots
		candidate.Usedmem += preload.Usedmem
		candidate.Usedcores += preload.Usedcores
	}
}

// releaseContainerUsage subtracts reserved usage from the node usage snapshot
// in place. Raw entries have Slots=0 and count as one; collapsed entries may
// represent several concurrent containers.
func releaseContainerUsage(node *allocator.NodeUsage, deviceType string, reserved device.ContainerDevices) {
	for _, r := range reserved {
		for _, deviceList := range node.Devices.DeviceLists {
			if !allocator.MatchesDevice(deviceList.Device, deviceType, r.UUID) {
				continue
			}
			deviceList.Device.Used = max(deviceList.Device.Used-max(r.Slots, 1), 0)
			deviceList.Device.Usedmem = max(deviceList.Device.Usedmem-r.Usedmem, 0)
			deviceList.Device.Usedcores = max(deviceList.Device.Usedcores-r.Usedcores, 0)
			break
		}
	}
}
