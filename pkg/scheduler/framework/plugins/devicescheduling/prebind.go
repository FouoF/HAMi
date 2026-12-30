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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/googletpu"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/device/remotegpu"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/nodelock"
)

const deliveryKey fwk.StateKey = Name + "/delivery"

// A delivery is created only for a real reservation. The binding cycle
// owns it until PostBind or the first Unreserve transfers it to cleanup.
type delivery struct {
	record         *cache.Record
	node           *corev1.Node
	vendors        []string
	locks          []string
	annotations    map[string]string
	remote         *remotegpu.RemoteGPUDevices
	started        bool
	patchAttempted bool
	failure        metrics.SchedulerFailureReason
	finish         sync.Once
}

func (d *delivery) Clone() fwk.StateData { return d }

func prepare(state fwk.CycleState, r *cache.Record, node *corev1.Node) error {
	d := &delivery{record: r, node: node.DeepCopy(), annotations: make(map[string]string)}
	state.Write(deliveryKey, d)
	for _, vendor := range slices.Sorted(maps.Keys(r.Info.RawDevices)) {
		if !slices.ContainsFunc(r.Info.RawDevices[vendor], func(row device.ContainerDevices) bool { return len(row) > 0 }) {
			continue
		}
		backend, ok := device.GetDevices()[vendor]
		if !ok {
			return fmt.Errorf("unregistered device vendor %s", vendor)
		}
		d.vendors = append(d.vendors, vendor)
		if vendor == remotegpu.RemoteGPUCommonWord {
			remote, ok := backend.(*remotegpu.RemoteGPUDevices)
			if !ok {
				return errors.New("invalid RemoteGPU backend")
			}
			if err := remote.Reserve(r.Info.Pod, r.Info.RawDevices, d.annotations); err != nil {
				return err
			}
			d.remote = remote
		}
	}
	return nil
}

func (d *delivery) unlock() error {
	for len(d.locks) > 0 {
		last := len(d.locks) - 1
		vendor := d.locks[last]
		if err := device.GetDevices()[vendor].ReleaseNodeLock(d.node, d.record.Info.Pod); err != nil {
			return fmt.Errorf("release %s lock: %w", vendor, err)
		}
		d.locks = d.locks[:last]
	}
	return nil
}

func (d *delivery) lock(ctx context.Context) error {
	deadline := time.Now().Add(config.NodeLockRetryTimeout)
	for _, vendor := range d.vendors {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			err := device.GetDevices()[vendor].LockNode(d.node, d.record.Info.Pod)
			if err == nil {
				d.locks = append(d.locks, vendor)
				break
			}
			if !nodelock.IsNodeLockContention(err) || !time.Now().Before(deadline) {
				return fmt.Errorf("acquire %s lock: %w", vendor, err)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(min(100*time.Millisecond, time.Until(deadline))):
			}
		}
	}
	return nil
}

func (p *Plugin) patch(ctx context.Context, current *corev1.Pod, annotations map[string]any, label any) (*corev1.Pod, error) {
	return p.patchMetadata(ctx, current, map[string]any{"annotations": annotations, "labels": map[string]any{util.AssignedNodeAnnotations: label}})
}

func (p *Plugin) patchMetadata(ctx context.Context, current *corev1.Pod, metadata map[string]any) (*corev1.Pod, error) {
	if current.UID == "" || current.ResourceVersion == "" {
		return nil, errors.New("missing pod identity for conditional allocation update")
	}
	metadata["uid"], metadata["resourceVersion"] = current.UID, current.ResourceVersion
	data, err := json.Marshal(map[string]any{"metadata": metadata})
	if err != nil {
		return nil, err
	}
	return p.client.CoreV1().Pods(current.Namespace).Patch(ctx, current.Name, k8stypes.MergePatchType, data, metav1.PatchOptions{})
}

func (*Plugin) PreBindPreFlight(_ context.Context, state fwk.CycleState, _ *corev1.Pod, _ string) (*fwk.PreBindPreFlightResult, *fwk.Status) {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}
	if r.attempt == "" {
		return nil, fwk.NewStatus(fwk.Skip)
	}
	return nil, nil
}

func (p *Plugin) PreBind(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, node string) *fwk.Status {
	d, err := readState[*delivery](state, deliveryKey)
	if err != nil {
		return fwk.AsStatus(err)
	}
	r := d.record
	d.failure = metrics.FailureReasonIdentity
	if p.allocations.Lookup(pod.UID) != r || r.Info.NodeID != node || r.Bound {
		return fwk.NewStatus(fwk.Error, "reservation ownership changed before PreBind")
	}
	ctx, span := startSpan(ctx, pod, "prebind", false)
	defer span.End()
	d.failure = metrics.FailureReasonLock
	if err := p.acquire(ctx, d); err != nil {
		return fwk.AsStatus(err)
	}
	d.failure = metrics.FailureReasonLookup
	current, err := p.client.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return fwk.AsStatus(err)
	}
	d.failure = metrics.FailureReasonIdentity
	if current.UID != pod.UID || current.DeletionTimestamp != nil || current.Spec.NodeName != "" || current.Spec.SchedulerName != pod.Spec.SchedulerName {
		return fwk.NewStatus(fwk.Error, "pod identity or scheduling target changed")
	}
	req, err := readState[*request](state, requestKey)
	if err != nil {
		return fwk.AsStatus(err)
	}
	requests, err := device.Resourcereqs(current)
	if err != nil {
		return fwk.AsStatus(err)
	}
	if !reflect.DeepEqual(requests, req.requests) || !maps.Equal(current.Annotations, pod.Annotations) {
		return fwk.NewStatus(fwk.Error, "pod device request or annotations changed before PreBind")
	}
	if d.remote != nil {
		if err := d.remote.ValidateReservedServer(current, r.Info.Devices); err != nil {
			return fwk.AsStatus(err)
		}
	}
	now := strconv.FormatInt(time.Now().Unix(), 10)
	d.annotations[util.AssignedNodeAnnotations] = node
	d.annotations[util.AssignedTimeAnnotations] = now
	d.annotations[util.AllocationIDAnnotation] = r.Attempt
	d.annotations[util.BindTimeAnnotations] = now
	for _, vendor := range d.vendors {
		if vendor != googletpu.GoogleTPUDevice {
			d.annotations[util.DeviceBindPhase] = util.DeviceBindAllocating
		}
		if vendor != remotegpu.RemoteGPUCommonWord {
			device.GetDevices()[vendor].PatchAnnotations(current.DeepCopy(), &d.annotations, r.Info.RawDevices)
		}
	}
	changes := map[string]any{nvidia.MigAllocationsAnnotation: nil}
	for k, v := range d.annotations {
		changes[k] = v
	}
	var label any
	if len(content.IsLabelValue(node)) == 0 {
		label = node
	}
	if p.allocations.Lookup(pod.UID) != r {
		return fwk.NewStatus(fwk.Error, "device reservation changed during PreBind")
	}
	d.failure = metrics.FailureReasonAnnotationPatch
	d.patchAttempted = true
	updated, err := p.patch(ctx, current, changes, label)
	if err != nil {
		return fwk.AsStatus(err)
	}
	for k, v := range d.annotations {
		if actual, ok := updated.Annotations[k]; !ok || actual != v {
			return fwk.NewStatus(fwk.Error, "device annotation changed during admission: "+k)
		}
	}
	d.failure = metrics.FailureReasonBind
	if d.remote != nil {
		d.started = true
		if err := d.remote.StartServer(ctx, updated); err != nil {
			return fwk.AsStatus(err)
		}
	}
	return nil
}

// reconcile reads the authoritative binding after a failed or ambiguous
// bind. Keep the reservation until a conditional rollback succeeds.
func (p *Plugin) reconcile(ctx context.Context, d *delivery) error {
	r := d.record
	info := r.Info
	if d.patchAttempted {
		current, err := p.client.CoreV1().Pods(info.Namespace).Get(ctx, info.Name, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil && current.UID == info.UID {
			if current.Spec.NodeName != "" {
				if current.Spec.NodeName != info.NodeID || current.Annotations[util.AllocationIDAnnotation] != r.Attempt {
					return fmt.Errorf("conflicting binding for %s", info.UID)
				}
				if d.remote != nil {
					d.remote.UnpinReservation(info.Pod, true)
				}
				return p.allocations.Confirm(info.UID, info.NodeID, r.Attempt)
			}
			if current.Annotations[util.AllocationIDAnnotation] == r.Attempt {
				changes := make(map[string]any, len(d.annotations))
				for k := range d.annotations {
					changes[k] = nil
				}
				if _, err := p.patch(ctx, current, changes, nil); err != nil {
					return err
				}
			}
		}
	}
	if d.remote != nil {
		if d.started && d.remote.StopServer(ctx, info.Pod) {
			return errors.New("remote binding not resolved")
		}
		d.remote.UnpinReservation(info.Pod, false)
		d.remote.ReleaseReservation(info.Pod)
	}
	if err := d.unlock(); err != nil {
		return err
	}
	if p.allocations.Unreserve(info.UID, info.NodeID, r.Attempt) {
		p.wake(waitKey{quota: info.Namespace})
		if d.remote != nil {
			p.wake(remoteFleet)
		}
		p.outcomes.ObserveBindRollback("bind", d.vendor(), d.failure)
		if p.recorder != nil {
			p.recorder.Eventf(info.Pod, nil, corev1.EventTypeWarning, "DeviceRollback", "Unreserve", "Released %s devices on %s", d.vendor(), info.NodeID)
		}
	}
	return nil
}

func (p *Plugin) rollback(d *delivery) {
	d.finish.Do(func() {
		if d.failure == "" {
			d.failure = metrics.FailureReasonBind
		}
		p.outcomes.ObserveAllocationFailure("bind", d.vendor(), d.failure)
		if err := p.reconcile(p.ctx, d); err != nil {
			klog.ErrorS(err, "Device rollback pending", "pod", klog.KObj(d.record.Info.Pod))
			p.allocations.MarkUncertain(d.record)
			if p.recorder != nil {
				p.recorder.Eventf(d.record.Info.Pod, nil, corev1.EventTypeWarning, "DeviceRollbackPending", "Unreserve", "Waiting for confirmation before releasing devices on %s", d.record.Info.NodeID)
			}
			p.pending.Inc()
			go func() {
				defer p.pending.Dec()
				for delay := time.Second; ; delay = min(2*delay, 30*time.Second) {
					select {
					case <-p.ctx.Done():
						return
					case <-time.After(delay):
					}
					if err := p.reconcile(p.ctx, d); err == nil {
						return
					} else {
						klog.ErrorS(err, "Retrying device rollback", "pod", klog.KObj(d.record.Info.Pod))
					}
				}
			}()
		}
	})
}
