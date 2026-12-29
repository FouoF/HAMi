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

package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/refit"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
)

// getPod fetches the latest pod state directly from the API server to ensure
// the refit uses current annotations and resourceVersion rather than potentially
// stale informer cache state. Also a test seam.
var getPod = func(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	ctx, cancel := context.WithTimeout(ctx, refitGetTimeout)
	defer cancel()
	return client.GetClient().CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
}

// patchPodAnnotations patches only the given annotations, with the pod's
// resourceVersion as a precondition so a stale refit cannot overwrite a
// newer update to the same annotations (for example Allocate consuming a
// to-allocate entry). Conflicts fail the refit; there is no retry with
// cached values. Also a test seam.
var patchPodAnnotations = func(ctx context.Context, pod *corev1.Pod, annotations map[string]string) error {
	metadata := map[string]any{"annotations": annotations}
	if pod.ResourceVersion != "" {
		metadata["resourceVersion"] = pod.ResourceVersion
	}
	payload, err := json.Marshal(map[string]any{"metadata": metadata})
	if err != nil {
		return err
	}
	// The refit holds the allocation lock that Filter also takes, so this
	// call must not block scheduling on an unreachable API server. The
	// device plugin gives up after numaRefitTimeout anyway.
	ctx, cancel := context.WithTimeout(ctx, refitPatchTimeout)
	defer cancel()
	_, err = client.GetClient().CoreV1().Pods(pod.Namespace).
		Patch(ctx, pod.Name, k8stypes.MergePatchType, payload, metav1.PatchOptions{})
	return err
}

// refitGetTimeout and refitPatchTimeout bound the live pod fetch and annotation
// patch. Together they fit within the device plugin's 2-second refit budget
// (numaRefitTimeout) so an unreachable or slow API server cannot hold the
// allocation lock against concurrent Filter calls indefinitely.
const (
	refitGetTimeout   = 1 * time.Second
	refitPatchTimeout = 1 * time.Second
)

// RefitNumaAllocation moves one container's device reservation onto a device
// from the caller-supplied allowed set, re-running the pod's normal
// policy-chain fit restricted to that set. The device plugin calls it (via
// the /refit route) when kubelet's Topology Manager restricted an allocation
// to replicas of devices the scheduler did not annotate; see issue #2080.
//
// The scheduler stays authoritative: the refit runs the same fit and
// capacity checks as scheduling, patches hami.io/vgpu-devices-to-allocate
// and hami.io/vgpu-devices-allocated together in one merge patch, and only
// then moves the in-memory reservation. Failures are reported in-band and
// leave both annotations and accounting untouched.
//
// ctx is the HTTP request context; it is propagated into the TokenReview so
// client disconnection or a timeout cancels the authentication call.
// token is the bearer token the caller presented (from the request's
// Authorization header, see routes.NumaRefit); it must belong to the
// device-plugin pod running on req.NodeName, see issue #2878.
func (s *Scheduler) RefitNumaAllocation(ctx context.Context, req device.NumaRefitRequest, token string) device.NumaRefitResponse {
	if err := refit.Authenticate(ctx, client.GetClient(), s.podLister, token, req.NodeName); err != nil {
		return numaRefitFailure(nil, "refit request failed caller authentication: %v", err)
	}

	if err := refit.Validate(req); err != nil {
		return numaRefitFailure(nil, "%v", err)
	}

	// Outcomes from here on are counted in the allocation metrics under the
	// refit phase. Refusals above are not: an unauthenticated caller could
	// drive them, and the device type is not validated before this point.
	refuse := func(pod *corev1.Pod, reason metrics.SchedulerFailureReason, format string, args ...any) device.NumaRefitResponse {
		s.GetAllocationMetrics().ObserveAllocationFailure("refit", req.DeviceType, reason)
		if pod == nil {
			return numaRefitFailure(nil, format, args...)
		}
		return s.numaRefitFailureEvent(pod, format, args...)
	}

	s.allocLock.Lock()
	defer s.allocLock.Unlock()

	key := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: k8stypes.UID(req.PodUID)}}
	pi, ok := s.podManager.GetPod(key)
	if !ok {
		return refuse(nil, metrics.FailureReasonLookup, "pod %s is not tracked by the scheduler", req.PodUID)
	}
	pod := pi.Pod
	if pod.Namespace != req.PodNamespace || pod.Name != req.PodName {
		return refuse(nil, metrics.FailureReasonIdentity, "pod %s does not match %s/%s", req.PodUID, req.PodNamespace, req.PodName)
	}
	if pi.NodeID != req.NodeName {
		return refuse(pod, metrics.FailureReasonIdentity, "pod %s/%s is tracked on node %s, not %s", pod.Namespace, pod.Name, pi.NodeID, req.NodeName)
	}

	livePod, err := getPod(ctx, req.PodNamespace, req.PodName)
	if err != nil {
		return refuse(pod, metrics.FailureReasonLookup, "cannot fetch live pod from API server: %v", err)
	}
	if livePod.UID != k8stypes.UID(req.PodUID) {
		return refuse(pod, metrics.FailureReasonIdentity, "live pod UID %s does not match requested UID %s", livePod.UID, req.PodUID)
	}
	pod = livePod

	quota := s.quotaManager.TrialUsage()
	quota.Exclude(pod)
	plan := refit.Build(req, pod, pi, quota, func() (*allocator.NodeUsage, error) {
		nodeNames := []string{req.NodeName}
		podsInfo := append(s.podManager.ListPodsInfoForNodes(&nodeNames), s.reservedFrom(pod, nil)...)
		if req.Strict {
			// Strict refits fail the pod, so account for devices planned for
			// nominated pods the same way Filter does. Best-effort refits keep
			// kubelet's own selection on failure and must not leave accounting
			// on a different device from the one the container uses.
			podsInfo = append(podsInfo, s.nominatedReservations(pod)...)
		}

		nodeUsageMap, _, failedNodes, err := s.nodesUsageFrom(&nodeNames, pod, podsInfo, nil)
		if err != nil {
			return nil, fmt.Errorf("cannot compute node usage: %v", err)
		}
		nodeUsage, ok := (*nodeUsageMap)[req.NodeName]
		if !ok {
			return nil, fmt.Errorf("node %s unavailable: %s", req.NodeName, failedNodes[req.NodeName])
		}

		return nodeUsage, nil
	})
	if plan.Err != nil {
		return refuse(pod, plan.Reason, "%v", plan.Err)
	}
	if plan.Annotations == nil {
		return device.NumaRefitResponse{Succeeded: true, ContainerDevices: device.EncodeContainerDevices(plan.After)}
	}
	annotations, current, newDevices := plan.Annotations, plan.Before, plan.After
	if err := patchPodAnnotations(ctx, pod, annotations); err != nil {
		patchReason := metrics.FailureReasonAnnotationPatch
		if apierrors.IsConflict(err) {
			patchReason = metrics.FailureReasonConflict
		}
		return refuse(pod, patchReason, "cannot patch pod annotations: %v", err)
	}

	s.quotaManager.RmUsage(pod, pi.Devices)

	// Rebuild the in-memory reservation from the patched annotations exactly
	// like the informer's add path does, so cached accounting and the
	// durable record cannot drift apart.
	patchedAnnotations := make(map[string]string, len(pod.Annotations)+len(annotations))
	maps.Copy(patchedAnnotations, pod.Annotations)
	maps.Copy(patchedAnnotations, annotations)
	if rawDevices, decodeErr := device.DecodePodDevices(device.SupportDevices, patchedAnnotations); decodeErr == nil {
		device.AlignLegacyInitSlots(pod, rawDevices)
		effective := device.CollapseInitContainerUsage(pod, rawDevices)
		if _, ok := s.podManager.ReplacePodDevices(key, effective, rawDevices); ok {
			s.quotaManager.AddUsage(pod, effective)
			s.recordRefitWrite(key.UID, req.DeviceType, req.ContainerIndex, current)
		} else {
			// Pod removals take allocLock, so the pod cannot leave the cache
			// while the refit holds it. This only guards against a future
			// caller that removes pods without the lock.
			klog.InfoS("pod left the scheduler cache during NUMA refit; annotations remain authoritative", "pod", klog.KObj(pod))
		}
	} else {
		s.quotaManager.AddUsage(pod, pi.Devices)
		klog.ErrorS(decodeErr, "cannot rebuild accounting from patched annotations; keeping previous usage", "pod", klog.KObj(pod))
	}

	message := fmt.Sprintf("NUMA refit moved container %d from %s to %s", req.ContainerIndex, containerDeviceIDs(current), containerDeviceIDs(newDevices))
	klog.InfoS(message, "pod", klog.KObj(pod), "node", req.NodeName)
	s.recordNumaRefitResultEvent(pod, message, nil)
	s.GetAllocationMetrics().ObserveAllocation("refit", req.DeviceType)
	return device.NumaRefitResponse{Succeeded: true, ContainerDevices: device.EncodeContainerDevices(newDevices)}
}

// refitWriteSettle is how long a refit skips updates that still show the
// old devices.
const refitWriteSettle = time.Minute

// refitWrite is a NUMA refit this replica made: the container, the devices
// it replaced, and when.
type refitWrite struct {
	deviceType     string
	containerIndex int
	replaced       []string
	at             time.Time
}

// predates reports whether an update is older than the refit: the container
// still has the replaced devices.
func (w refitWrite) predates(allocated device.PodDevices) bool {
	single := allocated[w.deviceType]
	if w.containerIndex >= len(single) {
		return false
	}
	return slices.Equal(containerDeviceIDs(single[w.containerIndex]), w.replaced)
}

// recordRefitWrite remembers a refit until the informer shows a newer state.
// See syncAllocationLocked. Callers hold allocLock.
func (s *Scheduler) recordRefitWrite(uid k8stypes.UID, deviceType string, containerIndex int, replaced device.ContainerDevices) {
	if s.refitWrites == nil {
		s.refitWrites = make(map[k8stypes.UID]refitWrite)
	}
	s.refitWrites[uid] = refitWrite{deviceType: deviceType, containerIndex: containerIndex, replaced: containerDeviceIDs(replaced), at: time.Now()}
}

// containerDeviceIDs extracts the UUIDs from a list of container devices.
func containerDeviceIDs(devices device.ContainerDevices) []string {
	ids := make([]string, 0, len(devices))
	for _, d := range devices {
		ids = append(ids, d.UUID)
	}
	return ids
}

// numaRefitFailure logs and wraps a refit refusal for the wire.
func numaRefitFailure(pod *corev1.Pod, format string, args ...any) device.NumaRefitResponse {
	reason := fmt.Sprintf(format, args...)
	if pod != nil {
		klog.InfoS("NUMA refit refused", "pod", klog.KObj(pod), "reason", reason)
	} else {
		klog.InfoS("NUMA refit refused", "reason", reason)
	}
	return device.NumaRefitResponse{Succeeded: false, FailureReason: reason}
}

// numaRefitFailureEvent additionally records a warning event on the pod.
func (s *Scheduler) numaRefitFailureEvent(pod *corev1.Pod, format string, args ...any) device.NumaRefitResponse {
	response := numaRefitFailure(pod, format, args...)
	s.recordNumaRefitResultEvent(pod, "", fmt.Errorf("%s", response.FailureReason))
	return response
}
