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
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
)

// StartAdmissionQuota keeps admission available before the scheduler wins
// its lease. Standby replicas observe bound allocations only. The leader
// switches to its own accounting (including reservations) after recovery.
func (p *Plugin) StartAdmissionQuota() (func() *device.QuotaManager, error) {
	factory := informers.NewSharedInformerFactory(p.client, 0)
	core := factory.Core().V1()
	q := new(device.QuotaManager)
	q.Reset()
	allocations := cache.New(q)
	observe := func(obj any) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return
		}
		if err := allocations.Observe(pod); err != nil {
			klog.ErrorS(err, "Cannot reconstruct admission quota usage", "pod", klog.KObj(pod))
		}
	}
	pods, err := core.Pods().Informer().AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: observe,
		UpdateFunc: func(old, obj any) {
			previous, ok := old.(*corev1.Pod)
			current, valid := obj.(*corev1.Pod)
			if ok && valid && previous.UID != current.UID {
				allocations.Delete(previous.UID)
			}
			observe(obj)
		},
		DeleteFunc: func(obj any) {
			if pod := deleted[corev1.Pod](obj); pod != nil {
				allocations.Delete(pod.UID)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	quotas, err := core.ResourceQuotas().Informer().AddEventHandler(quotaHandlers(q, nil, nil))
	if err != nil {
		return nil, err
	}

	var current atomic.Pointer[device.QuotaManager]
	stop := make(chan struct{})
	factory.Start(stop)
	go func() {
		defer close(stop)
		// Wait for the handlers, not just the underlying informer stores.
		for _, reg := range []toolscache.ResourceEventHandlerRegistration{pods, quotas} {
			select {
			case <-p.ctx.Done():
				return
			case <-reg.HasSyncedChecker().Done():
			}
		}
		current.Store(q)
		for _, ready := range p.synced {
			select {
			case <-p.ctx.Done():
				return
			case <-ready:
			}
		}
		current.Store(p.allocations.Quota())
	}()
	return func() *device.QuotaManager {
		if p.ctx.Err() != nil {
			return nil
		}
		return current.Load()
	}, nil
}
