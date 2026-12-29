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
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/device/hygon"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

// DeviceTypeMatches preserves HAMi's case-insensitive substring matching for
// mapping a registered request type to the corresponding node devices.
// Hygon keeps the request type "HCU" so existing allocation records stay on
// that device id. Prefixed models match the configured prefix.
func DeviceTypeMatches(availableType, requestedType string) bool {
	if hygon.IsHygonRequest(requestedType) {
		return hygon.ModelMatchesPrefix(availableType)
	}
	return strings.Contains(strings.ToLower(availableType), strings.ToLower(requestedType))
}

func GetNodeResources(list NodeUsage, t string) []*device.DeviceUsage {
	l := []*device.DeviceUsage{}
	for _, val := range list.Devices.DeviceLists {
		// One model name can contain another, like MR-V100 and MR-V100A.
		if val.Device.DeviceVendor != "" && val.Device.DeviceVendor != t {
			continue
		}
		if DeviceTypeMatches(val.Device.Type, t) {
			l = append(l, val.Device)
		}
	}
	return l
}

// Device IDs come from independent vendor registrations and are only unique
// within a backend. Keep the vendor in every scheduler lookup and usage key.
type deviceKey struct {
	vendor string
	id     string
}

func keyForDevice(d *device.DeviceUsage) deviceKey {
	vendor := d.DeviceVendor
	if vendor == "" {
		vendor = d.Type // Older node records may omit devicevendor.
	}
	return deviceKey{vendor: vendor, id: d.ID}
}

func MatchesDevice(d *device.DeviceUsage, vendor, id string) bool {
	if d.ID != id {
		return false
	}
	if d.DeviceVendor != "" {
		return d.DeviceVendor == vendor
	}
	return DeviceTypeMatches(d.Type, vendor)
}

func IsMIGRequest(request device.ContainerDeviceRequest, devices []*device.DeviceUsage, pod *corev1.Pod) bool {
	if request.Type != nvidia.NvidiaGPUDevice {
		return false
	}
	if pod != nil {
		if !nvidia.AllowsOperatingMode(pod.GetAnnotations(), nvidia.MigMode) {
			return false
		}
	}
	for _, dev := range devices {
		if dev.Mode == nvidia.MigMode {
			return true
		}
	}
	return false
}

func nodeDeviceBaseTypes(list policy.DeviceUsageList) map[string]struct{} {
	types := make(map[string]struct{})
	for _, dl := range list.DeviceLists {
		if dl.Device != nil {
			types[dl.Device.Type] = struct{}{}
		}
	}
	return types
}

func FitInDevices(node *NodeUsage, requests device.ContainerDeviceRequests, pod *corev1.Pod, nodeInfo *device.NodeInfo, devinput *device.PodDevices, weights util.DeviceScoringWeights) (bool, string) {
	return FitWithContext(node, requests, *device.NewSchedulingContext(pod, nodeInfo, devinput), devinput, weights)
}

func FitWithContext(node *NodeUsage, requests device.ContainerDeviceRequests, sched device.SchedulingContext, devinput *device.PodDevices, weights util.DeviceScoringWeights) (bool, string) {
	pod := sched.Pod
	sched.Allocated = devinput
	// Compute scores for all devices based on the request.
	for index := range node.Devices.DeviceLists {
		node.Devices.DeviceLists[index].ComputeScore(requests, weights)
	}

	// Process each device type in the request.
	for _, k := range requests {
		sort.Sort(node.Devices)

		devPlugin, ok := device.GetDevices()[k.Type]
		if !ok {
			errMsg := "Device type not found"
			klog.ErrorS(nil, errMsg, "pod", klog.KObj(pod), "type", k.Type, "node", node.Node.Name)
			return false, errMsg
		}

		typeDevices := GetNodeResources(*node, k.Type)
		if int(k.Nums) > len(typeDevices) && !IsMIGRequest(k, typeDevices, pod) {
			klog.V(5).InfoS(common.NodeInsufficientDevice, "pod", klog.KObj(pod),
				"request devices nums", k.Nums, "node device nums (type)", len(typeDevices), "type", k.Type)
			// Report it in the same form every device backend uses. common.ParseReason
			// reads only "<count>/<total> <Reason>", so the bare constant this used to
			// return was dropped and the pod got no event naming why the node was rejected.
			return false, common.GenReason(map[string]int{common.NodeInsufficientDevice: len(typeDevices)}, int(k.Nums))
		}

		fit, tmpDevs, reason := devPlugin.Fit(&sched, typeDevices, k)
		if !fit {
			return false, reason
		}

		// Note: need idx to pass &tmpDevs[k.Type][idx] to AddResourceUsage
		for idx, val := range tmpDevs[k.Type] {
			targetIdx := -1
			for nidx, v := range node.Devices.DeviceLists {
				if MatchesDevice(v.Device, k.Type, val.UUID) {
					targetIdx = nidx
					break
				}
			}
			if targetIdx == -1 {
				errMsg := fmt.Sprintf("Device with UUID %q not found on node %s after Fit", val.UUID, node.Node.Name)
				klog.ErrorS(nil, errMsg, "pod", klog.KObj(pod))
				return false, errMsg
			}
			d := node.Devices.DeviceLists[targetIdx].Device

			if err := devPlugin.AddResourceUsage(pod, d, &tmpDevs[k.Type][idx]); err != nil {
				klog.Errorf("AddResourceUsage failed for device %s: %v", d.ID, err)
				return false, fmt.Sprintf("AddResourceUsage failed for device %s: %v", d.ID, err)
			}
			klog.V(5).Infof("Allocated device %s: used=%d, cores=%d, mem=%d",
				d.ID, d.Used, d.Usedcores, d.Usedmem)
		}

		(*devinput)[k.Type] = append((*devinput)[k.Type], tmpDevs[k.Type])
	}
	return true, ""
}
