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
	"maps"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/amd"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

type NodeUsage struct {
	Node     *corev1.Node
	NodeInfo *device.NodeInfo
	Devices  policy.DeviceUsageList
}

func (n *NodeUsage) DeepCopy() *NodeUsage {
	if n == nil {
		return nil
	}
	var nodeInfoCopy *device.NodeInfo
	if n.NodeInfo != nil {
		nodeInfoCopy = &device.NodeInfo{
			ID:      n.NodeInfo.ID,
			Devices: make(map[string][]device.DeviceInfo, len(n.NodeInfo.Devices)),
		}
		if n.NodeInfo.Node != nil {
			nodeInfoCopy.Node = n.NodeInfo.Node.DeepCopy()
		}
		for vendor, devices := range n.NodeInfo.Devices {
			nodeInfoCopy.Devices[vendor] = device.DeepCopyDeviceInfos(devices)
		}
	}
	return &NodeUsage{
		Node:     n.Node.DeepCopy(),
		NodeInfo: nodeInfoCopy,
		Devices:  n.Devices.DeepCopy(),
	}
}

// CloneUsage copies only the device usage, which scoring writes. Node and
// NodeInfo are shared with n: FitInDevices and device Fit only read them.
func (n *NodeUsage) CloneUsage() *NodeUsage {
	if n == nil {
		return nil
	}
	return &NodeUsage{
		Node:     n.Node,
		NodeInfo: n.NodeInfo,
		Devices:  n.Devices.DeepCopy(),
	}
}

// NumaBindingRequested reports whether the pod requests numa-bind affinity.
func NumaBindingRequested(task *corev1.Pod) bool {
	if task == nil {
		return false
	}
	for _, key := range []string{nvidia.NumaBind, amd.AMDNumaBind} {
		if enforce, err := strconv.ParseBool(task.Annotations[key]); err == nil && enforce {
			return true
		}
	}
	return false
}

// BuildNodeUsage creates the mutable device-usage view used while scoring a task
// against node. The source NodeInfo is treated as an immutable cache snapshot.
func BuildNodeUsage(node *device.NodeInfo, task *corev1.Pod) *NodeUsage {
	userGPUPolicy := util.GetGPUSchedulerPolicyByPod(device.GPUSchedulerPolicy, task)
	nodeUsage := &NodeUsage{
		Node:     node.Node,
		NodeInfo: node,
		Devices: policy.DeviceUsageList{
			Policy:      userGPUPolicy,
			NumaBind:    NumaBindingRequested(task),
			DeviceLists: make([]*policy.DeviceListsScore, 0),
		},
	}
	for vendor, vendorDevices := range node.Devices {
		for _, d := range vendorDevices {
			deviceVendor := d.DeviceVendor
			if deviceVendor == "" {
				deviceVendor = vendor
			}
			nodeUsage.Devices.DeviceLists = append(nodeUsage.Devices.DeviceLists, &policy.DeviceListsScore{
				Score: 0,
				Device: &device.DeviceUsage{
					ID:           d.ID,
					Index:        d.Index,
					Used:         0,
					Count:        d.Count,
					Usedmem:      0,
					Totalmem:     d.Devmem,
					Totalcore:    d.Devcore,
					Usedcores:    0,
					MigProfiles:  d.MIGProfiles,
					Mode:         d.Mode,
					Type:         d.Type,
					DeviceVendor: deviceVendor,
					Numa:         d.Numa,
					Health:       d.Health,
					// PodInfos is left nil: every consumer ranges over it or
					// appends to it, and this runs once per device per node on
					// every Filter call.
					CustomInfo: maps.Clone(d.CustomInfo),
				},
			})
		}
	}
	return nodeUsage
}

func migAllocationUsage(allocation nvidia.MigAllocation) device.MigAllocation {
	usage := device.MigAllocation{
		Profile: allocation.Profile, Placement: allocation.Placement,
		MigUUID:      allocation.MigUUID,
		RuntimeReady: allocation.MigUUID != "" && allocation.GPUInstanceID != nil && allocation.ComputeInstanceID != nil,
	}
	if allocation.GPUInstanceID != nil {
		usage.GPUInstanceID = *allocation.GPUInstanceID
	}
	if allocation.ComputeInstanceID != nil {
		usage.ComputeInstanceID = *allocation.ComputeInstanceID
	}
	return usage
}

// AddPod accounts for a single effective allocation selected by the caller.
func (node *NodeUsage) AddPod(p *device.PodInfo) {
	allocationsByGPU := map[string][]nvidia.MigAllocation{}
	if slotRaw, ok := p.Annotations[nvidia.MigAllocationsAnnotation]; ok {
		if allocations, err := nvidia.DecodeMigAllocations(slotRaw); err == nil {
			for _, allocation := range allocations {
				allocationsByGPU[allocation.GPUUUID] = append(allocationsByGPU[allocation.GPUUUID], allocation)
			}
		}
	}
	for devType, podsingleds := range p.Devices {
		for _, ctrdevs := range podsingleds {
			for _, udevice := range ctrdevs {
				matched := false
				for _, d := range node.Devices.DeviceLists {
					deviceID := udevice.UUID
					if MatchesDevice(d.Device, devType, deviceID) {
						matched = true
						// Raw entries carry no slot count; clamp to at least one.
						slots := max(udevice.Slots, 1)
						d.Device.Used += slots
						d.Device.Usedmem += udevice.Usedmem
						if accounting, ok := device.GetDevices()[udevice.Type].(device.CoreMaskAccounting); ok {
							d.Device.Usedcores = accounting.AccumulateCores(d.Device.Usedcores, udevice.Usedcores)
						} else {
							d.Device.Usedcores += udevice.Usedcores
						}
						d.Device.PodInfos = append(d.Device.PodInfos, p)

						if allocations := allocationsByGPU[udevice.UUID]; devType == nvidia.NvidiaGPUDevice && len(allocations) > 0 {
							if strings.Compare(d.Device.Mode, "hami-core") == 0 {
								klog.Errorf("found a mig task running on a hami-core GPU\n")
								d.Device.Health = false
								continue
							}
							allocation := allocations[0]
							allocationsByGPU[udevice.UUID] = allocations[1:]
							d.Device.MigAllocationsInUse = append(d.Device.MigAllocationsInUse, migAllocationUsage(allocation))
							continue
						}
						if d.Device.Mode == nvidia.MigMode {
							klog.ErrorS(nil, "MIG Pod lacks a matching profile/placement reservation", "pod", klog.KRef(p.Namespace, p.Name), "gpuUUID", udevice.UUID)
							d.Device.Health = false
						}
					}
				}
				if !matched {
					klog.ErrorS(nil, "pod allocated unknown or stale device resources", "pod", klog.KRef(p.Namespace, p.Name), "nodeID", p.NodeID, "gpuUUID", udevice.UUID)
				}
			}
		}
	}
	for gpuUUID, allocations := range allocationsByGPU {
		if len(allocations) == 0 {
			continue
		}
		matched := false
		for _, d := range node.Devices.DeviceLists {
			if !MatchesDevice(d.Device, nvidia.NvidiaGPUDevice, gpuUUID) {
				continue
			}
			matched = true
			if d.Device.Mode != nvidia.MigMode {
				klog.ErrorS(nil, "unconsumed MIG reservations reference a non-MIG device", "pod", klog.KRef(p.Namespace, p.Name), "gpuUUID", gpuUUID, "reservations", len(allocations))
				d.Device.Health = false
				break
			}
			for _, allocation := range allocations {
				d.Device.MigAllocationsInUse = append(d.Device.MigAllocationsInUse, migAllocationUsage(allocation))
			}
			klog.InfoS("restored MIG reservations missing from cached Pod devices", "pod", klog.KRef(p.Namespace, p.Name), "gpuUUID", gpuUUID, "reservations", len(allocations))
			break
		}
		if !matched {
			klog.ErrorS(nil, "unconsumed MIG reservations reference an unknown device", "pod", klog.KRef(p.Namespace, p.Name), "gpuUUID", gpuUUID, "reservations", len(allocations))
			for _, d := range node.Devices.DeviceLists {
				if d.Device.DeviceVendor == nvidia.NvidiaGPUDevice && d.Device.Mode == nvidia.MigMode {
					d.Device.Health = false
				}
			}
		}
	}
	klog.V(5).Infof("usage: pod %v assigned %v %v", p.Name, p.NodeID, p.Devices)
}
