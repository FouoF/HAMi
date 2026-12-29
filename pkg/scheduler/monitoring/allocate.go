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

package monitoring

import (
	"slices"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8stypes "k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/util"
	nodelockutil "github.com/Project-HAMi/HAMi/pkg/util/nodelock"
)

// RequestType returns a bounded device label for a scheduling request.
func RequestType(requests device.PodDeviceRequests) string {
	types := make(map[string]struct{})
	for _, container := range requests {
		for deviceType := range container {
			types[deviceType] = struct{}{}
		}
	}
	if len(types) == 0 {
		return "unknown"
	}
	if len(types) > 1 {
		return "mixed"
	}
	for deviceType := range types {
		return deviceType
	}
	return "unknown"
}

// AllocationType returns the single allocated device type, or a
// bounded fallback when the allocation contains zero or multiple types.
// Types with only empty rows are Filter padding and are skipped.
func AllocationType(devices device.PodDevices) string {
	types := make(map[string]struct{})
	for deviceType, rows := range devices {
		if !slices.ContainsFunc(rows, func(row device.ContainerDevices) bool { return len(row) > 0 }) {
			continue
		}
		types[deviceType] = struct{}{}
	}
	if len(types) == 0 {
		return "unknown"
	}
	if len(types) > 1 {
		return "mixed"
	}
	for deviceType := range types {
		return deviceType
	}
	return "unknown"
}

// AllocateTracker counts each device-plugin result or timeout once per bind.
type AllocateTracker struct {
	Profile      string // Empty for the extender, which observes all HAMi allocations.
	timeoutLock  sync.Mutex
	timedOutPods map[k8stypes.UID]string
}

// ObserveResult counts the device plugin result once, when bind-phase leaves allocating.
func (s *AllocateTracker) ObserveResult(oldPod, newPod *corev1.Pod, outcomes *metrics.SchedulerOutcomeMetrics, podType func(*corev1.Pod) string) {
	if oldPod.UID != newPod.UID {
		s.Clear(oldPod)
		return
	}
	if s.Profile != "" && newPod.Spec.SchedulerName != s.Profile {
		return
	}
	if oldPod.Annotations[util.DeviceBindPhase] != util.DeviceBindAllocating ||
		newPod.Annotations[util.DeviceBindPhase] == util.DeviceBindAllocating {
		return
	}

	if s.Clear(newPod) {
		klog.InfoS("Allocate result after timeout was not counted", "pod", klog.KObj(newPod), "bindPhase", newPod.Annotations[util.DeviceBindPhase])
		return
	}
	switch newPod.Annotations[util.DeviceBindPhase] {
	case util.DeviceBindSuccess:
		deviceType := podType(newPod)
		outcomes.ObserveAllocation("allocate", deviceType)
		if d, ok := AllocationDuration(newPod, time.Now()); ok {
			outcomes.ObserveAllocationDuration(deviceType, d)
		}
	case util.DeviceBindFailed:
		outcomes.ObserveAllocationFailure("allocate", podType(newPod), metrics.FailureReasonDevicePlugin)
	}
}

// AllocationDuration returns the seconds from the pod's bind-time to now.
// It reports false when bind-time is missing, malformed, or in the future.
func AllocationDuration(pod *corev1.Pod, now time.Time) (float64, bool) {
	bindTime, err := strconv.ParseInt(pod.Annotations[util.BindTimeAnnotations], 10, 64)
	if err != nil {
		return 0, false
	}
	d := now.Sub(time.Unix(bindTime, 0)).Seconds()
	if d < 0 {
		return 0, false
	}
	return d, true
}

// waitingForAllocate reports whether the pod is bound to a node and still
// waits for the device plugin.
func waitingForAllocate(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodPending &&
		pod.Spec.NodeName != "" &&
		pod.Status.StartTime == nil &&
		pod.Annotations[util.DeviceBindPhase] == util.DeviceBindAllocating
}

// MarkTimeout records the pod's current bind as timed out. It reports
// false when this bind was already counted or no longer waits for the device plugin.
func (s *AllocateTracker) MarkTimeout(podsByName corelisters.PodLister, pod *corev1.Pod) bool {
	bindTime := pod.Annotations[util.BindTimeAnnotations]
	s.timeoutLock.Lock()
	defer s.timeoutLock.Unlock()
	if s.timedOutPods[pod.UID] == bindTime {
		return false
	}
	cur, err := podsByName.Pods(pod.Namespace).Get(pod.Name)
	if err != nil || cur.UID != pod.UID || !waitingForAllocate(cur) ||
		cur.Annotations[util.BindTimeAnnotations] != bindTime {
		return false
	}
	if s.timedOutPods == nil {
		s.timedOutPods = make(map[k8stypes.UID]string)
	}
	s.timedOutPods[pod.UID] = bindTime
	return true
}

// Clear forgets the pod's timed-out bind. It reports true when
// the pod's current bind was already counted as a timeout.
func (s *AllocateTracker) Clear(pod *corev1.Pod) bool {
	s.timeoutLock.Lock()
	defer s.timeoutLock.Unlock()
	bindTime, ok := s.timedOutPods[pod.UID]
	if !ok {
		return false
	}
	delete(s.timedOutPods, pod.UID)
	return bindTime == pod.Annotations[util.BindTimeAnnotations]
}

// ObserveTimeouts counts pods that wait for the device plugin longer
// than the node lock timeout. Each bind is counted once.
func (s *AllocateTracker) ObserveTimeouts(podsByName corelisters.PodLister, outcomes *metrics.SchedulerOutcomeMetrics, podType func(*corev1.Pod) string, now time.Time) {
	pods, err := podsByName.List(labels.NewSelector())
	if err != nil {
		klog.ErrorS(err, "Failed to list pods for allocate timeouts")
		return
	}
	for _, pod := range pods {
		if (s.Profile != "" && pod.Spec.SchedulerName != s.Profile) || !waitingForAllocate(pod) {
			continue
		}
		d, ok := AllocationDuration(pod, now)
		if !ok || d <= nodelockutil.NodeLockTimeout.Seconds() {
			continue
		}
		if s.MarkTimeout(podsByName, pod) {
			outcomes.ObserveAllocationFailure("allocate", podType(pod), metrics.FailureReasonTimeout)
		}
	}
}
