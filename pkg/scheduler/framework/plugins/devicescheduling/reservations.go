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
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	corelisters "k8s.io/client-go/listers/core/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
)

func (p *Plugin) watchReservations(h fwk.Handle) error {
	client, err := dynamic.NewForConfig(h.KubeConfig())
	if err != nil {
		return err
	}
	api := client.Resource(reservation.Resource)
	ctx, cancel := context.WithTimeout(p.ctx, 10*time.Second)
	defer cancel()
	if _, err := api.List(ctx, metav1.ListOptions{Limit: 1}); err != nil {
		return fmt.Errorf("list GPUReservations: %w", err)
	}
	informer := dynamicinformer.NewDynamicSharedInformerFactory(client, 0).ForResource(reservation.Resource).Informer()
	update := func(old k8stypes.UID, obj any) {
		object, ok := obj.(*unstructured.Unstructured)
		if !ok {
			klog.Fatalf("unexpected GPUReservation event %T", obj)
		}
		r := new(reservation.Reservation)
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, r); err != nil {
			klog.Fatalf("invalid GPUReservation: %v", err)
		}
		p.allocations.ReplaceReservation(old, r)
	}
	reg, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { update("", obj) },
		UpdateFunc: func(old, obj any) {
			previous, ok := old.(*unstructured.Unstructured)
			if !ok {
				klog.Fatalf("unexpected old GPUReservation %T", old)
			}
			update(previous.GetUID(), obj)
		},
		DeleteFunc: func(obj any) {
			if r := deleted[unstructured.Unstructured](obj); r != nil {
				p.allocations.ReplaceReservation(r.GetUID(), nil)
			}
		},
	})
	if err != nil {
		return err
	}
	p.synced = append(p.synced, reg.HasSyncedChecker().Done())
	pods := h.SharedInformerFactory().Core().V1().Pods().Lister()
	go informer.Run(p.ctx.Done())
	go wait.UntilWithContext(p.ctx, func(ctx context.Context) {
		if p.Ready() {
			p.syncReservations(ctx, api, pods)
		}
	}, time.Second)
	return nil
}

func (p *Plugin) syncReservations(ctx context.Context, api dynamic.NamespaceableResourceInterface, pods corelisters.PodLister) {
	p.deletedOwners.Prune(time.Now())
	counted := map[string][]*reservation.Reservation{}
	for _, r := range p.allocations.Reservations() {
		node := r.Spec.NodeName
		owners, err := pods.Pods(r.Namespace).List(labels.Everything())
		if err != nil {
			klog.ErrorS(err, "Cannot list GPUReservation owners")
			return
		}
		status, err := p.reservationStatus(r, owners, counted[node])
		if err != nil {
			klog.ErrorS(err, "Cannot determine GPUReservation status", "reservation", r.Name)
			return
		}
		if status.Phase != reservation.Released {
			counted[node] = append(counted[node], r)
		}
		if status.Phase == "" || status == r.Status {
			continue
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]string{"uid": string(r.UID), "resourceVersion": r.ResourceVersion}, "status": status})
		if err != nil {
			klog.ErrorS(err, "Encode GPUReservation status")
			return
		}
		writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err = api.Namespace(r.Namespace).Patch(writeCtx, r.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{}, "status")
		cancel()
		if err != nil {
			klog.ErrorS(err, "Update GPUReservation status", "reservation", r.Name)
			return
		}
	}
}

func (p *Plugin) reservationStatus(r *reservation.Reservation, pods []*corev1.Pod, counted []*reservation.Reservation) (reservation.Status, error) {
	release := func(reason string) (reservation.Status, error) {
		return reservation.Status{Phase: reservation.Released, Message: reason}, nil
	}
	if r.Expired() {
		return release("the time limit has passed")
	}
	if err := r.SelectorError(); err != nil {
		return release(err.Error())
	}

	for _, pod := range pods {
		if !r.Owns(pod) {
			continue
		}

		if pod.Spec.NodeName == "" {
			if a := p.allocations.Lookup(pod.UID); a != nil && r.ConsumedBy(pod, a.Info.NodeID, a.Info.Devices) {
				return r.Status, nil
			}
			continue
		}
		if r.Spec.PodUID != "" {
			return release("owner bound on " + pod.Spec.NodeName)
		}
		devices, err := device.DecodePodDevices(device.SupportDevices, pod.Annotations)
		if err != nil {
			return reservation.Status{}, err
		}
		if r.UsesReservedDevices(pod.Spec.NodeName, devices) {
			return release("owner uses reserved GPU")
		}
	}
	if r.Spec.PodUID != "" && p.deletedOwners.Has(r.Spec.PodUID) {
		return release("owner was deleted")
	}
	if r.Status.Phase == reservation.Held {
		return r.Status, nil
	}
	v := p.allocations.View(r.Spec.NodeName)
	if v.Inventory == nil {
		return release("node has no registered devices")
	}
	own := r.Claim()
	usage := allocator.BuildNodeUsage(v.Inventory, own.Pod)
	for uid, a := range v.Records {
		if slices.Contains(r.Spec.TakesOver, uid) {
			delete(v.Records, uid)
			continue
		}
		usage.AddPod(a.Info)
	}
	usage.AddPod(own.PodInfo)
	for _, entry := range cache.Held(counted, own.Pod, v.Records, nil) {
		usage.AddPod(entry)
	}
	if reason := r.Misfit(usage, common.CordonedDevices(v.Inventory.Node.Annotations)); reason != "" {
		return release(reason)
	}
	return reservation.Status{Phase: reservation.Held}, nil
}
