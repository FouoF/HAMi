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
	"slices"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
)

type peakUsageSnapshot struct {
	used      int64
	usedcores int64
	usedmem   int64
	// mig preserves fragmented MIG placements. Used/cores/mem alone cannot
	// describe which slices are taken, so successive scoreNode calls on a
	// shared NodeUsage would otherwise reuse the same placement.
	mig []device.MigAllocation
}

func snapshotPeakUsage(devices policy.DeviceUsageList) map[deviceKey]peakUsageSnapshot {
	peakUsage := make(map[deviceKey]peakUsageSnapshot)
	for _, dl := range devices.DeviceLists {
		peakUsage[keyForDevice(dl.Device)] = peakUsageSnapshot{
			used:      dl.Device.Used,
			usedcores: dl.Device.Usedcores,
			usedmem:   dl.Device.Usedmem,
			mig:       slices.Clone(dl.Device.MigAllocationsInUse),
		}
	}
	return peakUsage
}

// peakCores merges the core usage of two scheduling phases on one device.
// Core-mask backends union the masks, since the phases can hold different
// core IDs. Other backends keep the larger count.
func peakCores(dev *device.DeviceUsage, a, b int64) int64 {
	if accounting, ok := device.GetDevices()[dev.DeviceVendor].(device.CoreMaskAccounting); ok {
		return accounting.AccumulateCores(a, b)
	}
	return max(a, b)
}

// mergeMigAllocations adds the slices of extra that are not in base yet. Unlike
// memory and cores, a slice of an init container is not free for later
// containers, so the phases of a pod add up.
func mergeMigAllocations(base, extra []device.MigAllocation) []device.MigAllocation {
	for _, allocation := range extra {
		if !slices.ContainsFunc(base, func(a device.MigAllocation) bool { return a.Placement == allocation.Placement }) {
			base = append(base, allocation)
		}
	}
	return base
}

func updatePeakUsage(peakUsage map[deviceKey]peakUsageSnapshot, nodeCopy *NodeUsage) {
	for _, dl := range nodeCopy.Devices.DeviceLists {
		key := keyForDevice(dl.Device)
		p, ok := peakUsage[key]
		if !ok {
			peakUsage[key] = peakUsageSnapshot{
				used:      dl.Device.Used,
				usedcores: dl.Device.Usedcores,
				usedmem:   dl.Device.Usedmem,
				mig:       slices.Clone(dl.Device.MigAllocationsInUse),
			}
			continue
		}
		p.used = max(p.used, dl.Device.Used)
		p.usedcores = peakCores(dl.Device, p.usedcores, dl.Device.Usedcores)
		p.usedmem = max(p.usedmem, dl.Device.Usedmem)
		p.mig = mergeMigAllocations(p.mig, dl.Device.MigAllocationsInUse)
		peakUsage[key] = p
	}
}

func applyPeakUsage(node *NodeUsage, appNodeCopy *NodeUsage, peakUsage map[deviceKey]peakUsageSnapshot) {
	for _, dl := range node.Devices.DeviceLists {
		key := keyForDevice(dl.Device)
		var appDev *device.DeviceUsage
		for _, adl := range appNodeCopy.Devices.DeviceLists {
			if keyForDevice(adl.Device) == key {
				appDev = adl.Device
				break
			}
		}
		finalUsed := int64(0)
		finalCores := int64(0)
		finalMem := int64(0)
		var mig []device.MigAllocation
		if appDev != nil {
			finalUsed = appDev.Used
			finalCores = appDev.Usedcores
			finalMem = appDev.Usedmem
			mig = slices.Clone(appDev.MigAllocationsInUse)
		}
		if p, ok := peakUsage[key]; ok {
			if p.used > finalUsed {
				finalUsed = p.used
			}
			finalCores = peakCores(dl.Device, finalCores, p.usedcores)
			if p.usedmem > finalMem {
				finalMem = p.usedmem
			}
			mig = mergeMigAllocations(mig, p.mig)
		}
		dl.Device.Used = finalUsed
		dl.Device.Usedcores = finalCores
		dl.Device.Usedmem = finalMem
		dl.Device.MigAllocationsInUse = mig
	}
}
