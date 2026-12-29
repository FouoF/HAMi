/*
Copyright 2024 The HAMi Authors.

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

package allocator

import (
	"math/bits"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/awsneuron"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

// FitInDevices keys rows by request type ("NVIDIA") while nodes may register model-specific types ("NVIDIA A100-SXM4-40GB"); union both so padding never drops fitted rows.
func allocationTypeKeys(resourceReqs device.PodDeviceRequests, baseTypes map[string]struct{}) map[string]struct{} {
	allocTypes := make(map[string]struct{}, len(baseTypes))
	for typ := range baseTypes {
		allocTypes[typ] = struct{}{}
	}
	for _, ctrReqs := range resourceReqs {
		for _, req := range ctrReqs {
			allocTypes[req.Type] = struct{}{}
		}
	}
	return allocTypes
}

func SidecarInitIndexes(task *corev1.Pod) map[int]struct{} {
	idx := make(map[int]struct{})
	for i := range task.Spec.InitContainers {
		if util.IsSidecarContainer(&task.Spec.InitContainers[i]) {
			idx[i] = struct{}{}
		}
	}
	return idx
}

func allocateInitContainers(appNodeCopy *NodeUsage, nodeID string, resourceReqs device.PodDeviceRequests, sched *device.SchedulingContext, allocTypes map[string]struct{}, sidecarIdx map[int]struct{}, numInitContainers int, peakUsage map[deviceKey]peakUsageSnapshot, weights util.DeviceScoringWeights) (device.PodDevices, bool, string) {
	task := sched.Pod
	initAllocs := make(device.PodDevices)

	for i, req := range resourceReqs {
		if i >= numInitContainers {
			break
		}
		if len(req) == 0 {
			for typ := range allocTypes {
				initAllocs[typ] = append(initAllocs[typ], device.ContainerDevices{})
			}
			continue
		}
		if _, isSidecar := sidecarIdx[i]; isSidecar {
			fit, reason := FitWithContext(appNodeCopy, req, *sched, &initAllocs, weights)
			if !fit {
				klog.V(4).InfoS("Sidecar container does not fit",
					"pod", klog.KObj(task), "node", nodeID, "containerIndex", i, "reason", reason)
				return nil, false, reason
			}
			updatePeakUsage(peakUsage, appNodeCopy)
		} else {
			nodeCopy := appNodeCopy.CloneUsage()
			fit, reason := FitWithContext(nodeCopy, req, *sched, &initAllocs, weights)
			if !fit {
				klog.V(4).InfoS("Init container does not fit",
					"pod", klog.KObj(task), "node", nodeID, "containerIndex", i, "reason", reason)
				return nil, false, reason
			}
			updatePeakUsage(peakUsage, nodeCopy)
		}
		for typ := range allocTypes {
			if len(initAllocs[typ]) == i {
				initAllocs[typ] = append(initAllocs[typ], device.ContainerDevices{})
			}
		}
	}
	return initAllocs, true, ""
}

func allocateAppContainers(devices device.PodDevices, appNodeCopy *NodeUsage, resourceReqs device.PodDeviceRequests, sched *device.SchedulingContext, allocTypes map[string]struct{}, numInitContainers int, nodeID string, weights util.DeviceScoringWeights) (string, bool) {
	task := sched.Pod
	appIndex := 0
	for ctrid, n := range resourceReqs {
		if ctrid < numInitContainers {
			continue
		}
		sums := 0
		for _, k := range n {
			sums += int(k.Nums)
		}
		if sums == 0 {
			for typ := range allocTypes {
				devices[typ] = append(devices[typ], device.ContainerDevices{})
			}
			appIndex++
			continue
		}
		fit, reason := FitWithContext(appNodeCopy, n, *sched, &devices, weights)
		if !fit {
			klog.V(4).InfoS(common.NodeUnfitPod, "pod", klog.KObj(task), "node", nodeID, "reason", reason)
			return reason, false
		}
		for typ := range allocTypes {
			if len(devices[typ]) == numInitContainers+appIndex {
				devices[typ] = append(devices[typ], device.ContainerDevices{})
			}
		}
		appIndex++
	}
	return "", true
}

// NeuronReservedCores counts the core identities reserved after Fit resolves
// the node's geometry, using the same accounting as the pod and quota caches.
func NeuronReservedCores(pod *corev1.Pod, allocations device.PodSingleDevice) int64 {
	if len(allocations) == 0 {
		return 0
	}
	reserved := device.CollapseInitContainerUsage(pod, device.PodDevices{awsneuron.AWSNeuronDevice: allocations})
	var cores int64
	for _, containerDevices := range reserved[awsneuron.AWSNeuronDevice] {
		for _, allocation := range containerDevices {
			cores += int64(bits.OnesCount32(uint32(allocation.Usedcores)))
		}
	}
	return cores
}

// Plan is a successful single-node trial. The caller decides whether to
// propagate its peak usage to the next trial on the same node.
type Plan struct {
	Devices device.PodDevices
	trial   *NodeUsage
	peak    map[deviceKey]peakUsageSnapshot
}

// Apply updates only a caller-owned usage view, never the scheduler cache.
func (p *Plan) Apply(node *NodeUsage) {
	applyPeakUsage(node, p.trial, p.peak)
}

// Allocate leaves the caller's usage intact, including on partial failures.
func Allocate(node *NodeUsage, sched *device.SchedulingContext, requests device.PodDeviceRequests, weights util.DeviceScoringWeights) (*Plan, string) {
	types := allocationTypeKeys(requests, nodeDeviceBaseTypes(node.Devices))
	return AllocateInPlace(node.CloneUsage(), sched, requests, types, weights)
}

// AllocateInPlace is for repeated capacity probes on a disposable working
// copy. Failed probes can leave partial allocations in the working copy.
func AllocateInPlace(node *NodeUsage, sched *device.SchedulingContext, requests device.PodDeviceRequests, types map[string]struct{}, weights util.DeviceScoringWeights) (*Plan, string) {
	peak := snapshotPeakUsage(node.Devices)
	count := len(sched.Pod.Spec.InitContainers)
	devices, fit, reason := allocateInitContainers(node, sched.NodeInfo.ID, requests, sched, types, SidecarInitIndexes(sched.Pod), count, peak, weights)
	if !fit {
		return nil, reason
	}
	if reason, fit := allocateAppContainers(devices, node, requests, sched, types, count, sched.NodeInfo.ID, weights); !fit {
		return nil, reason
	}
	return &Plan{Devices: devices, trial: node, peak: peak}, ""
}
