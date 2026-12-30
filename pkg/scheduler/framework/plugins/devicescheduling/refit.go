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
	"context"
	"fmt"
	"maps"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/refit"
)

func (p *Plugin) Refit(ctx context.Context, req device.NumaRefitRequest, token string) device.NumaRefitResponse {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	fail := func(err error) device.NumaRefitResponse { return device.NumaRefitResponse{FailureReason: err.Error()} }
	if !p.Ready() {
		return fail(fmt.Errorf("scheduler not ready"))
	}
	if err := refit.Authenticate(ctx, p.client, p.pods, token, req.NodeName); err != nil {
		return fail(err)
	}
	if err := refit.Validate(req); err != nil {
		return fail(err)
	}
	refuse := func(reason metrics.SchedulerFailureReason, err error) device.NumaRefitResponse {
		p.outcomes.ObserveAllocationFailure("refit", req.DeviceType, reason)
		return fail(err)
	}
	pod, err := p.client.CoreV1().Pods(req.PodNamespace).Get(ctx, req.PodName, metav1.GetOptions{})
	if err != nil {
		return refuse(metrics.FailureReasonLookup, err)
	}
	if p.recovery.blocked(req.NodeName, pod) {
		return refuse(metrics.FailureReasonConflict, fmt.Errorf("recovering device delivery on %s", req.NodeName))
	}
	layout, err := cache.DecodeBound(pod)
	if err != nil {
		return refuse(metrics.FailureReasonInternal, err)
	}
	v := p.allocations.View(req.NodeName)
	old := v.Records[pod.UID]
	if string(pod.UID) != req.PodUID || pod.Spec.NodeName != req.NodeName || pod.DeletionTimestamp != nil || layout == nil || old == nil || !old.Bound || old.Attempt != layout.Attempt || !reflect.DeepEqual(old.Info.RawDevices, layout.Info.RawDevices) {
		return refuse(metrics.FailureReasonIdentity, fmt.Errorf("pod %s has no matching bound allocation on %s", req.PodUID, req.NodeName))
	}
	held := cache.Held(v.Reservations, pod, v.Records, nil)
	quota := p.allocations.Quota().TrialUsage()
	quota.Exclude(pod)
	plan := refit.Build(req, pod, old.Info, quota, func() (*allocator.NodeUsage, error) {
		if v.Inventory == nil {
			return nil, fmt.Errorf("no inventory for %s", req.NodeName)
		}
		usage := allocator.BuildNodeUsage(v.Inventory, pod)
		for _, record := range v.Records {
			usage.AddPod(record.Info)
		}
		entries := held
		if req.Strict && p.nominator != nil {
			requests, err := device.Resourcereqs(pod)
			if err != nil {
				return nil, err
			}
			trial := request{requests: requests, nominated: make(map[string]nominations)}
			p.collectNominations(ctx, pod, req.NodeName, trial.nominated)
			var nominees []*device.PodInfo
			if _, st := trial.protect(usage, v.Records, quota, v, &nominees, new(device.RemoteUsage)); st != nil {
				return nil, st.AsError()
			}
			entries = cache.Held(v.Reservations, pod, v.Records, nominees)
		}
		for _, entry := range entries {
			usage.AddPod(entry)
		}
		return usage, nil
	})
	if plan.Err != nil {
		return refuse(plan.Reason, plan.Err)
	}
	success := device.NumaRefitResponse{Succeeded: true, ContainerDevices: device.EncodeContainerDevices(plan.After)}
	if plan.Annotations == nil {
		return success
	}
	proposed := pod.DeepCopy()
	maps.Copy(proposed.Annotations, plan.Annotations)
	next, err := cache.DecodeBound(proposed)
	if err != nil {
		return refuse(metrics.FailureReasonInternal, err)
	}
	if err := p.allocations.BeginRefit(v, next, held); err != nil {
		return refuse(metrics.FailureReasonConflict, err)
	}
	updated, err := p.patchMetadata(ctx, pod, map[string]any{"annotations": plan.Annotations})
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			p.allocations.FinishRefit(next, false)
		} else {
			go p.resolveRefit(pod, next)
		}
		patchReason := metrics.FailureReasonAnnotationPatch
		if apierrors.IsConflict(err) {
			patchReason = metrics.FailureReasonConflict
		}
		return refuse(patchReason, err)
	}
	if updated.UID != pod.UID || !matchesLayout(updated, next) {
		go p.resolveRefit(pod, next)
		return refuse(metrics.FailureReasonAnnotationPatch, fmt.Errorf("patched allocation differs from NUMA plan for %s", pod.UID))
	}
	p.allocations.FinishRefit(next, true)
	p.wake(waitKey{quota: pod.Namespace})
	p.outcomes.ObserveAllocation("refit", req.DeviceType)
	if p.recorder != nil {
		p.recorder.Eventf(pod, nil, corev1.EventTypeNormal, "DeviceRefit", "Refit", "Updated container %d on %s", req.ContainerIndex, req.NodeName)
	}
	return success
}

func matchesLayout(pod *corev1.Pod, next *cache.Record) bool {
	for _, key := range device.SupportDevices {
		if pod.Annotations[key] != next.Info.Annotations[key] {
			return false
		}
	}
	return true
}

// A timeout does not prove that a patch failed. If the original version
// still exists, advance it conditionally to fence the outstanding request.
func (p *Plugin) resolveRefit(old *corev1.Pod, next *cache.Record) {
	err := wait.PollUntilContextCancel(p.ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		current, err := p.client.CoreV1().Pods(old.Namespace).Get(ctx, old.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || err == nil && current.UID != old.UID {
			p.allocations.FinishRefit(next, false)
			return true, nil
		}
		if err != nil {
			return false, nil
		}
		if current.ResourceVersion == old.ResourceVersion {
			if _, err := p.patchMetadata(ctx, old, map[string]any{"annotations": map[string]string{"hami.io/refit-fence": old.ResourceVersion}}); err != nil {
				return false, nil
			}
		}
		committed := matchesLayout(current, next)
		p.allocations.FinishRefit(next, committed)
		if committed {
			p.wake(waitKey{quota: current.Namespace})
		}
		return true, nil
	})
	if err != nil && p.ctx.Err() == nil {
		klog.ErrorS(err, "Resolve NUMA refit", "pod", old.UID)
	}
}
