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
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/remotegpu"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/monitoring"
)

func NewWithHandle(ctx context.Context, h fwk.Handle, victims GroupVictims, limits PlacementLimits) (*Plugin, error) {
	if err := limits.validate(); err != nil {
		return nil, err
	}
	if victims == nil {
		return nil, fmt.Errorf("missing PodGroup victim reader")
	}
	p := newPlugin(ctx, h.ClientSet(), cache.New(device.NewQuotaManager()), h, victims, limits)
	p.waiting.activator = h
	p.recorder = h.EventRecorder()
	p.allocate.Profile = h.ProfileName()
	if err := p.registerInformers(h.SharedInformerFactory()); err != nil {
		return nil, err
	}
	var reconcileReservations func(context.Context)
	if config.GPUReservations {
		var err error
		reconcileReservations, err = p.registerReservations(h)
		if err != nil {
			return nil, err
		}
	}
	// Recovery waits for all informer handlers and adds the final readiness
	// gate. Start workers that read Ready only after p.synced is complete.
	p.recoverInitial(h.ProfileName())
	if reconcileReservations != nil {
		go wait.UntilWithContext(ctx, reconcileReservations, time.Second)
	}
	p.startRemoteGPU(h.SharedInformerFactory().Core().V1().Pods().Informer().HasSynced)
	go wait.UntilWithContext(ctx, func(context.Context) {
		if p.Ready() {
			p.allocate.ObserveTimeouts(p.pods, p.outcomes, p.allocationType, time.Now())
		}
	}, 15*time.Second)
	return p, nil
}

func deleted[T any](obj any) *T {
	if tombstone, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	value, ok := obj.(*T)
	if !ok {
		klog.ErrorS(fmt.Errorf("unexpected object %T", obj), "Cannot process informer deletion")
		return nil
	}
	return value
}

func (p *Plugin) registerInformers(factory informers.SharedInformerFactory) error {
	core := factory.Core().V1()
	nodes := core.Nodes().Informer()
	pods := core.Pods().Informer()
	p.pods = core.Pods().Lister()
	quotas := core.ResourceQuotas().Informer()
	onPod := func(obj any) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return
		}
		if !pending(pod) {
			p.waiting.forget(pod.UID)
		}
		if changed, err := p.allocations.ObserveChanges(pod); err != nil {
			klog.ErrorS(err, "Cannot reconstruct device allocation", "pod", klog.KObj(pod), "node", pod.Spec.NodeName)
		} else if changed {
			p.wake(waitKey{quota: pod.Namespace})
		}
	}
	// One informer registration processes its notifications sequentially.
	initialized := make(map[string]bool)
	var fleetRevision uint64
	onNode := func(obj any) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return
		}
		if !labels.SelectorFromSet(config.NodeLabelSelector).Matches(labels.Set(node.Labels)) {
			p.allocations.RemoveInventory(node.Name)
			return
		}
		info := &device.NodeInfo{ID: node.Name, Node: node, Devices: make(map[string][]device.DeviceInfo)}
		for vendor, backend := range device.GetDevices() {
			ds, err := backend.GetNodeDevices(*node.DeepCopy())
			if err != nil {
				klog.V(5).InfoS("No usable inventory", "node", node.Name, "vendor", vendor, "reason", err)
				continue
			}
			if len(ds) == 0 {
				continue
			}
			healthy, _ := backend.CheckHealth(vendor, node.DeepCopy())
			if !healthy {
				continue
			}
			if !initialized[vendor] {
				p.outcomes.InitDeviceType(vendor)
				initialized[vendor] = true
			}
			for _, d := range ds {
				info.Devices[vendor] = append(info.Devices[vendor], *d)
			}
		}
		if len(info.Devices) == 0 {
			p.allocations.RemoveInventory(node.Name)
			return
		}
		previous := p.allocations.SetInventory(info)
		p.lastSync.Store(time.Now().Unix())
		if remote, ok := device.GetDevices()[remotegpu.RemoteGPUCommonWord].(*remotegpu.RemoteGPUDevices); ok && len(info.Devices[remotegpu.RemoteGPUCommonWord]) > 0 {
			// Client nodes publish the same fleet at different times. A pod
			// pinned to a later node must get another chance when it catches up.
			if rev := remote.AvailabilityRevision(); rev != fleetRevision || previous == nil || !reflect.DeepEqual(previous.Devices[remotegpu.RemoteGPUCommonWord], info.Devices[remotegpu.RemoteGPUCommonWord]) {
				fleetRevision = rev
				p.wake(remoteFleet)
			}
		}
	}
	// A resync also picks up changes to a remote pool that do not update
	// the annotations of the node on which a client runs.
	nodeReg, err := nodes.AddEventHandlerWithResyncPeriod(toolscache.ResourceEventHandlerFuncs{
		AddFunc: onNode, UpdateFunc: func(_, obj any) { onNode(obj) }, DeleteFunc: func(obj any) {
			if n := deleted[corev1.Node](obj); n != nil {
				p.allocations.RemoveInventory(n.Name)
			}
		},
	}, 30*time.Second)
	if err != nil {
		return err
	}
	podReg, err := pods.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: onPod, UpdateFunc: func(old, obj any) {
			previous, ok := old.(*corev1.Pod)
			current, valid := obj.(*corev1.Pod)
			if ok && valid {
				p.allocate.ObserveResult(previous, current, p.outcomes, p.allocationType)
			}
			if ok && valid && previous.UID != current.UID {
				if config.GPUReservations {
					p.deletedOwners.Add(previous.UID, time.Now())
				}
				p.removePod(previous)
			}
			onPod(obj)
		},
		DeleteFunc: func(obj any) {
			if pod := deleted[corev1.Pod](obj); pod != nil {
				p.allocate.Clear(pod)
				if config.GPUReservations {
					p.deletedOwners.Add(pod.UID, time.Now())
				}
				p.removePod(pod)
			}
		},
	})
	if err != nil {
		return err
	}
	quotaReg, err := quotas.AddEventHandler(p.quotaHandlers())
	if err != nil {
		return err
	}
	for _, reg := range []toolscache.ResourceEventHandlerRegistration{nodeReg, podReg, quotaReg} {
		p.synced = append(p.synced, reg.HasSyncedChecker().Done())
	}
	return nil
}

func (p *Plugin) quotaHandlers() toolscache.ResourceEventHandlerFuncs {
	return quotaHandlers(p.allocations.Quota(), p.recorder, p.wake)
}

func quotaHandlers(q *device.QuotaManager, recorder events.EventRecorderLogger, wake func(waitKey)) toolscache.ResourceEventHandlerFuncs {
	warn := func(previous, current *corev1.ResourceQuota) {
		if recorder == nil {
			return
		}
		for _, message := range monitoring.QuotaWarnings(previous, current) {
			recorder.Eventf(current, nil, corev1.EventTypeWarning, monitoring.QuotaKeyNotEnforced, "ValidateQuota", "%s", message)
		}
	}
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if quota, ok := obj.(*corev1.ResourceQuota); ok {
				q.AddQuota(quota)
				warn(nil, quota)
			}
		},
		UpdateFunc: func(old, obj any) {
			previous, ok := old.(*corev1.ResourceQuota)
			current, valid := obj.(*corev1.ResourceQuota)
			if ok && valid {
				q.UpdateQuota(previous, current)
				if wake != nil && !equality.Semantic.DeepEqual(previous.Spec, current.Spec) {
					wake(waitKey{quota: current.Namespace})
				}
				warn(previous, current)
			}
		},
		DeleteFunc: func(obj any) {
			if quota := deleted[corev1.ResourceQuota](obj); quota != nil {
				q.DelQuota(quota)
				if wake != nil {
					wake(waitKey{quota: quota.Namespace})
				}
			}
		},
	}
}

func (p *Plugin) removePod(pod *corev1.Pod) {
	p.waiting.forget(pod.UID)
	if p.allocations.Delete(pod.UID) {
		p.wake(waitKey{quota: pod.Namespace})
	}
}
