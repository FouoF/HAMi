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
	"sync"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/device/remotegpu"
)

// A pod may hit different blockers on different nodes. Keep only identities,
// never assumed pods or cycle state. RemoteGPU has one cluster-wide fleet.
type waitKey struct {
	quota       string
	reservation k8stypes.UID
	fleet       bool
}

var remoteFleet = waitKey{fleet: true}

type waitIndex struct {
	activator fwk.PodActivator
	mu        sync.Mutex
	byKey     map[waitKey]map[k8stypes.UID]k8stypes.NamespacedName
	byPod     map[k8stypes.UID]sets.Set[waitKey]

	// A change can race the gap between reading the cache and recording a
	// rejection. Only retain revisions while checks overlap an update.
	checking int
	revision uint64
	changed  map[waitKey]uint64
}

func (w *waitIndex) begin() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.checking++
	return w.revision
}

func (w *waitIndex) forget(uid k8stypes.UID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.removeLocked(uid)
}

func (w *waitIndex) removeLocked(uid k8stypes.UID) {
	for key := range w.byPod[uid] {
		delete(w.byKey[key], uid)
		if len(w.byKey[key]) == 0 {
			delete(w.byKey, key)
		}
	}
	delete(w.byPod, uid)
}

func (p *Plugin) finishCheck(pod *corev1.Pod, rev uint64, keys []waitKey) {
	w := &p.waiting
	w.mu.Lock()
	retry := false
	for _, key := range keys {
		if w.changed[key] > rev {
			retry = true
			break
		}
	}
	w.checking--
	if w.checking == 0 {
		w.changed = nil
	}
	if len(keys) == 0 || w.activator == nil {
		w.mu.Unlock()
		return
	}
	uid := pod.UID
	nn := k8stypes.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
	if retry {
		w.removeLocked(uid)
		w.mu.Unlock()
		p.activate(map[k8stypes.UID]k8stypes.NamespacedName{uid: nn})
		return
	}
	defer w.mu.Unlock()
	if w.byPod[uid] == nil {
		// Delete may have run while a parallel Filter was still evaluating.
		if p.pendingPod(uid, nn) == nil {
			return
		}
		if w.byPod == nil {
			w.byPod = make(map[k8stypes.UID]sets.Set[waitKey])
			w.byKey = make(map[waitKey]map[k8stypes.UID]k8stypes.NamespacedName)
		}
		w.byPod[uid] = sets.New[waitKey]()
	}
	for _, key := range keys {
		if w.byKey[key] == nil {
			w.byKey[key] = make(map[k8stypes.UID]k8stypes.NamespacedName)
		}
		w.byKey[key][uid] = nn
		w.byPod[uid].Insert(key)
	}
}

// Call only after publishing the new view and releasing cache locks.
func (p *Plugin) wake(key waitKey) {
	w := &p.waiting
	w.mu.Lock()
	if w.checking > 0 {
		w.revision++
		if w.changed == nil {
			w.changed = make(map[waitKey]uint64)
		}
		w.changed[key] = w.revision
	}
	pods := w.byKey[key]
	delete(w.byKey, key)
	for uid := range pods {
		w.removeLocked(uid)
	}
	w.mu.Unlock()
	if len(pods) > 0 {
		p.activate(pods)
	}
}

func (p *Plugin) pendingPod(uid k8stypes.UID, nn k8stypes.NamespacedName) *corev1.Pod {
	pod, err := p.pods.Pods(nn.Namespace).Get(nn.Name)
	if err != nil || pod.UID != uid || !pending(pod) {
		return nil
	}
	return pod
}

func (p *Plugin) activate(ids map[k8stypes.UID]k8stypes.NamespacedName) {
	pods := make(map[string]*corev1.Pod, len(ids))
	for uid, nn := range ids {
		if pod := p.pendingPod(uid, nn); pod != nil {
			pods[nn.String()] = pod
		}
	}
	if len(pods) > 0 {
		p.waiting.activator.Activate(klog.FromContext(p.ctx), pods)
	}
}

// Track actual quota checks, not formatted, vendor-specific failure messages.
type quotaProbe struct {
	*device.HypotheticalUsage
	blocked bool
}

func (q *quotaProbe) FitQuotaForPod(pod *corev1.Pod, mem, cores int64, vendor string) bool {
	ok := q.HypotheticalUsage.FitQuotaForPod(pod, mem, cores, vendor)
	q.blocked = q.blocked || !ok
	return ok
}

func pending(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && pod.Spec.NodeName == "" && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed
}

// A failed allocation can depend on multiple constraints. Keep the actual
// quota rejection and the holds and fleet relevant to the requested vendors.
// Rechecking fit remains the allocator's job.
func allocationBlockers(pod *corev1.Pod, requests device.PodDeviceRequests, held []*device.PodInfo, quotaBlocked bool) []waitKey {
	var keys []waitKey
	if quotaBlocked {
		keys = append(keys, waitKey{quota: pod.Namespace})
	}
	var local, remote bool
	for _, row := range requests {
		local = local || row[nvidia.NvidiaGPUDevice].Nums > 0
		remote = remote || row[remotegpu.RemoteGPUCommonWord].Nums > 0
	}
	if remote {
		keys = append(keys, remoteFleet)
	}
	if local {
		for _, r := range held {
			keys = append(keys, waitKey{reservation: r.UID})
		}
	}
	return keys
}
