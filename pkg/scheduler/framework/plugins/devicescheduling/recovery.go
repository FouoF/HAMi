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
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/remotegpu"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/admission"
	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/nodelock"
)

// A leader may have stopped after writing annotations but before binding.
// Isolate only the affected nodes and UIDs. A remote booking also blocks
// the shared pool across client nodes until its ownership is resolved.
type recovery struct {
	mu      sync.RWMutex
	pending map[k8stypes.UID]*corev1.Pod
}

func (r *recovery) blocked(node string, pod *corev1.Pod) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for uid, old := range r.pending {
		if uid == pod.UID || old.Annotations[util.AssignedNodeAnnotations] == node || old.Annotations[remotegpu.LupineServerAnno] != "" && remotegpu.PodRequestsRemoteGPU(pod) {
			return true
		}
	}
	return false
}

func (p *Plugin) recoverInitial(profile string) {
	initial := make(chan struct{})
	gates := p.synced
	p.synced = append(p.synced, initial)
	go func() {
		for _, gate := range gates {
			select {
			case <-p.ctx.Done():
				return
			case <-gate:
			}
		}
		pods, err := p.pods.List(labels.Everything())
		if err != nil {
			klog.Fatalf("list initial HAMi allocations: %v", err)
		}
		pending := map[k8stypes.UID]*corev1.Pod{}
		for _, pod := range pods {
			if pod.Spec.SchedulerName == profile && pod.Spec.NodeName == "" && pod.Annotations[util.AllocationIDAnnotation] != "" && pod.Annotations[util.AssignedNodeAnnotations] != "" {
				pending[pod.UID] = pod
			}
		}
		p.recovery.pending = pending
		close(initial)
		if len(pending) == 0 {
			return
		}
		err = wait.PollUntilContextCancel(p.ctx, 2*time.Second, true, func(ctx context.Context) (bool, error) {
			for uid, pod := range pending {
				if err := p.recoverOne(ctx, pod); err != nil {
					klog.ErrorS(err, "Cannot recover device allocation", "pod", uid)
					continue
				}
				p.recovery.mu.Lock()
				delete(pending, uid)
				p.recovery.mu.Unlock()
			}
			return len(pending) == 0, nil
		})
		if err != nil && p.ctx.Err() == nil {
			klog.ErrorS(err, "Recover initial HAMi allocations")
		}
	}()
}

func (p *Plugin) recoverOne(ctx context.Context, old *corev1.Pod) error {
	live, err := p.client.CoreV1().Pods(old.Namespace).Get(ctx, old.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if live.UID != old.UID {
		return nil
	}
	if live.Spec.NodeName != "" {
		return p.allocations.Observe(live)
	}
	attempt := live.Annotations[util.AllocationIDAnnotation]
	if attempt != "" {
		if attempt != old.Annotations[util.AllocationIDAnnotation] || old.Annotations[util.AssignedNodeAnnotations] != live.Annotations[util.AssignedNodeAnnotations] {
			return fmt.Errorf("different allocation for %s", old.UID)
		}
		remove := map[string]any{}
		for _, key := range admission.SchedulerOwnedAnnotationKeys() {
			if _, ok := live.Annotations[key]; ok {
				remove[key] = nil
			}
		}
		for key := range live.Annotations {
			if strings.HasPrefix(key, remotegpu.VisibleDevicesAnnoPrefix) {
				remove[key] = nil
			}
		}
		if _, err := p.patch(ctx, live, remove, nil); err != nil {
			return err
		}
	}
	if old.Annotations[remotegpu.LupineServerAnno] != "" {
		remote, ok := device.GetDevices()[remotegpu.RemoteGPUCommonWord].(*remotegpu.RemoteGPUDevices)
		if !ok || remote.StopServer(ctx, old) {
			return fmt.Errorf("unresolved remote allocation for %s", old.UID)
		}
	}
	node, err := p.client.CoreV1().Nodes().Get(ctx, old.Annotations[util.AssignedNodeAnnotations], metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	lock := node.Annotations[nodelock.NodeLockKey]
	if lock == "" {
		return nil
	}
	_, ns, name, err := nodelock.ParseNodeLock(lock)
	if err != nil {
		return err
	}
	if ns != old.Namespace || name != old.Name {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": node.ResourceVersion, "uid": node.UID, "annotations": map[string]any{nodelock.NodeLockKey: nil}}})
	if err != nil {
		return err
	}
	_, err = p.client.CoreV1().Nodes().Patch(ctx, node.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{})
	return err
}
