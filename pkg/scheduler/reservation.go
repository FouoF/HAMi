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
	"cmp"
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
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

const (
	reservationHeld        = reservation.Held
	reservationReleased    = reservation.Released
	reservationSyncTimeout = 30 * time.Second
	reservationInterval    = time.Second
	// maxReservationTTL is the largest ttlSeconds the CRD accepts.
	maxReservationTTL = reservation.MaxTTL
)

var gpuReservations = reservation.Resource

type gpuReservation = reservation.Reservation
type gpuReservationSpec = reservation.Spec
type reservedDevice = reservation.Device
type gpuReservationStatus = reservation.Status
type gpuClaim = reservation.Claim

type deletedOwners = reservation.DeletedOwners

// startReservations starts the informer of GPUReservations. Without them in
// the cache Filter would give away what is held, so an error stops the start.
func (s *Scheduler) startReservations(dynamicClient dynamic.Interface) error {
	s.dynamicClient = dynamicClient
	informer := dynamicinformer.NewDynamicSharedInformerFactory(s.dynamicClient, defaultResync).ForResource(gpuReservations)
	s.reservationLister = informer.Lister()
	go informer.Informer().Run(s.stopCh)
	ctx, cancel := context.WithTimeout(context.Background(), reservationSyncTimeout)
	defer cancel()
	if !cache.WaitForCacheSync(ctx.Done(), informer.Informer().HasSynced) {
		return fmt.Errorf("the GPUReservation cache did not sync in %s, check the CRD and the RBAC of the scheduler", reservationSyncTimeout)
	}
	go func() {
		ticker := time.NewTicker(reservationInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.syncReservations()
			case <-s.stopCh:
				return
			}
		}
	}()
	return nil
}

// activeReservations returns the reservations that are not released, the held
// ones first and then the oldest.
func (s *Scheduler) activeReservations() []*gpuReservation {
	if s.reservationLister == nil {
		return nil
	}
	objs, err := s.reservationLister.List(labels.Everything())
	if err != nil {
		klog.ErrorS(err, "Failed to list GPU reservations")
		return nil
	}
	var active []*gpuReservation
	for _, obj := range objs {
		object, ok := obj.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		r := &gpuReservation{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, r); err != nil {
			klog.ErrorS(err, "Ignoring a GPU reservation that cannot be read")
			continue
		}
		if r.Status.Phase != reservationReleased {
			active = append(active, r)
		}
	}
	slices.SortFunc(active, func(a, b *gpuReservation) int {
		if a.Status.Phase != b.Status.Phase {
			return -cmp.Compare(a.Status.Phase, b.Status.Phase)
		}
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.UID, b.UID))
	})
	return active
}

// reservationsAgainst returns the reservations that count for task next to
// podsInfo. The members of a gang are no exception: their reservations keep each
// other out.
func (s *Scheduler) reservationsAgainst(task *corev1.Pod, podsInfo []*device.PodInfo) []*gpuReservation {
	active := s.activeReservations()
	if len(active) == 0 {
		return nil
	}
	return slices.DeleteFunc(active, func(r *gpuReservation) bool {
		return r.Expired() || s.ownerDeleted(r) || r.SelectorError() != nil || r.Owns(task) || r.Consumed(podsInfo)
	})
}

// reservedFrom returns pod cache entries that hold reserved devices back from
// task, once the pods in gone have ended. Callers hold allocLock.
func (s *Scheduler) reservedFrom(task *corev1.Pod, gone map[k8stypes.UID]struct{}) []*device.PodInfo {
	podsInfo := s.podManager.ListPodsInfo()
	reservations := s.reservationsAgainst(task, podsInfo)
	if len(reservations) == 0 {
		return nil
	}
	claims := make([]gpuClaim, len(reservations))
	for i, r := range reservations {
		claims[i] = r.Claim()
	}
	return reservation.Entries(claims, without(podsInfo, gone))
}

// InspectReservedMemory returns the memory in MiB that Held reservations keep
// from other pods, by node and GPU UUID. What the pods in takesOver still use is
// left out, it counts as allocated. It does not take allocLock, so reading the
// metrics never makes Filter wait.
func (s *Scheduler) InspectReservedMemory() map[string]map[string]int64 {
	if s.leaderManager != nil && !s.leaderManager.IsLeader() {
		return nil
	}
	podsInfo := s.podManager.ListPodsInfo()
	var claims []gpuClaim
	for _, r := range s.reservationsAgainst(&corev1.Pod{}, podsInfo) {
		if r.Status.Phase == reservationHeld {
			claims = append(claims, r.Claim())
		}
	}
	reserved := map[string]map[string]int64{}
	for _, entry := range reservation.Entries(claims, podsInfo) {
		if reserved[entry.NodeID] == nil {
			reserved[entry.NodeID] = map[string]int64{}
		}
		for _, d := range slices.Concat(entry.Devices[nvidia.NvidiaGPUDevice]...) {
			reserved[entry.NodeID][d.UUID] += d.Usedmem
		}
	}
	return reserved
}

// expectReservationOwners returns pod cache entries for the reservations against
// task, and those of them that stand for a task pod in place of its reservations:
// the pods that wait for the devices and fit there, as Filter would place them.
func (s *Scheduler) expectReservationOwners(task *corev1.Pod, requests device.PodDeviceRequests, podsInfo []*device.PodInfo) (entries, owners []*device.PodInfo) {
	reservations := s.reservationsAgainst(task, podsInfo)
	if len(reservations) == 0 {
		return nil, nil
	}
	pods := s.waitingOwners(reservations)
	holds := make([]gpuClaim, len(reservations))
	over := make([]bool, len(reservations))
	reservedFor := slices.Repeat([]int{-1}, len(reservations))
	for i, r := range reservations {
		holds[i] = r.Claim()
	}
	var placed []gpuClaim
	// claimsWithout returns all claims but the holds that skip names.
	claimsWithout := func(skip func(i int) bool) []gpuClaim {
		claims := slices.Clone(placed)
		for i, hold := range holds {
			if !over[i] && !skip(i) {
				claims = append(claims, hold)
			}
		}
		return claims
	}
	// place returns what pod j gets on the node of reservation i. Its own
	// reservations end with that, unless they are meant for another pod.
	place := func(i, j int) (gpuClaim, bool) {
		pod, nodeID := pods[j], reservations[i].Spec.NodeName
		var reserved []reservedDevice
		var takesOver []k8stypes.UID
		claims := claimsWithout(func(k int) bool {
			r := reservations[k]
			if !r.Owns(pod) || reservedFor[k] >= 0 && reservedFor[k] != j {
				return false
			}
			if r.Spec.NodeName == nodeID {
				reserved, takesOver = append(reserved, r.Spec.Devices...), append(takesOver, r.Spec.TakesOver...)
			}
			return true
		})
		devices := s.placeOwner(pod, nodeID, reserved, claims, slices.DeleteFunc(slices.Clone(podsInfo), func(pi *device.PodInfo) bool {
			return slices.Contains(takesOver, pi.UID)
		}))
		return gpuClaim{PodInfo: &device.PodInfo{Pod: pod, NodeID: nodeID, Devices: devices}, TakesOver: takesOver}, devices != nil
	}

	candidates := make([][]int, len(reservations))
	for i, r := range reservations {
		for j, pod := range pods {
			if !r.Owns(pod) {
				continue
			}
			if _, fits := place(i, j); fits {
				candidates[i] = append(candidates[i], j)
			}
		}
	}
	matched := matchReservations(candidates, len(pods))
	for j, i := range matched {
		if i >= 0 {
			reservedFor[i] = j
		}
	}
	expected := make([]bool, len(pods))
	for j, i := range matched {
		if i < 0 {
			continue
		}
		// An earlier pod can have taken the room next to the reservation.
		if owner, fits := place(i, j); fits {
			expected[j] = true
			placed = append(placed, owner)
			for k, r := range reservations {
				over[k] = over[k] || r.ConsumedBy(owner.Pod, owner.NodeID, owner.Devices) && (reservedFor[k] < 0 || reservedFor[k] == j)
			}
		}
	}
	// As in consumed, an owner can also end a reservation meant for another pod.
	for i, r := range reservations {
		over[i] = over[i] || slices.ContainsFunc(placed, func(owner gpuClaim) bool {
			return r.ConsumedBy(owner.Pod, owner.NodeID, owner.Devices)
		})
	}

	// Where the pod does not fit, the reservation still costs task the room of a
	// pod or more. Let it stand for the pod then, instead of counting both.
	for i, r := range reservations {
		j := -1
		for k, pod := range pods {
			if !expected[k] && r.Owns(pod) && !sameSuperpodTask(pod, task) {
				j = k
				break
			}
		}
		if over[i] || j < 0 {
			continue
		}
		room := func(skip bool) int64 {
			claims := claimsWithout(func(k int) bool { return skip && k == i })
			usage, _, _, err := s.nodesUsageFrom(&[]string{r.Spec.NodeName}, task, slices.Concat(podsInfo, reservation.Entries(claims, podsInfo)), nil)
			if err != nil {
				return 0
			}
			limits, err := s.hostResourceFitLimits(task, *usage, reservation.Entries(placed, podsInfo)...)
			if err != nil || (*usage)[r.Spec.NodeName] == nil {
				return 0
			}
			return s.countFittingPods((*usage)[r.Spec.NodeName], task, requests, limits[r.Spec.NodeName])
		}
		if room(false) < room(true) {
			expected[j] = true
			holds[i].Pod = pods[j]
		}
	}
	entries = reservation.Entries(claimsWithout(func(int) bool { return false }), podsInfo)
	return entries, slices.Clone(entries[:len(placed)])
}

// placeOwner returns the devices that pod would get on the node next to claims
// and podsInfo, on the reserved GPUs if it fits there, or nil.
func (s *Scheduler) placeOwner(pod *corev1.Pod, nodeID string, reserved []reservedDevice, claims []gpuClaim, podsInfo []*device.PodInfo) device.PodDevices {
	usage, _, _, err := s.nodesUsageFrom(&[]string{nodeID}, pod, slices.Concat(podsInfo, reservation.Entries(claims, podsInfo)), nil)
	if err != nil || (*usage)[nodeID] == nil {
		return nil
	}
	all := (*usage)[nodeID]
	node := s.currentNode(nodeID, all.Node)
	if node.Spec.Unschedulable || !topologyGangMemberMatchesNode(pod, node) {
		return nil
	}
	if ctx := s.prepareSuperpodContext(pod, resolveNodeSchedulerPolicy(pod)); ctx != nil && ctx.TaskAnchored {
		if _, joins := ctx.Superpods[node.Labels[util.SuperPodIDLabel]]; !joins {
			return nil
		}
	}
	requests, err := device.Resourcereqs(pod)
	if err != nil {
		return nil
	}
	weights, err := util.GetDeviceScoringWeightsByPod(pod)
	if err != nil {
		return nil
	}
	onReserved := all.DeepCopy()
	onReserved.Devices.DeviceLists = slices.DeleteFunc(onReserved.Devices.DeviceLists, func(d *policy.DeviceListsScore) bool {
		return !slices.ContainsFunc(reserved, func(r reservedDevice) bool {
			return allocator.MatchesDevice(d.Device, nvidia.NvidiaGPUDevice, r.UUID)
		})
	})
	for _, candidate := range []*NodeUsage{onReserved, all} {
		if result := s.scoreNode(nodeID, candidate, requests, pod, "", nil, weights); result.score != nil {
			return device.CollapseInitContainerUsage(pod, result.score.Devices)
		}
	}
	return nil
}

// waitingOwners returns the live pods that wait for NVIDIA GPUs, the only ones
// reserved, and that one of reservations is for, in a fixed order.
func (s *Scheduler) waitingOwners(reservations []*gpuReservation) []*corev1.Pod {
	if s.podLister == nil {
		return nil
	}
	pods, err := s.podLister.List(labels.Everything())
	if err != nil {
		klog.ErrorS(err, "Failed to list the pods of GPU reservations")
		return nil
	}
	pods = slices.DeleteFunc(slices.Clone(pods), func(pod *corev1.Pod) bool {
		if pod.Spec.NodeName != "" || util.IsPodInTerminatedState(pod) || util.IsPodTerminating(pod) ||
			!slices.ContainsFunc(reservations, func(r *gpuReservation) bool { return r.Owns(pod) }) {
			return true
		}
		_, allocated := s.podManager.GetPod(pod)
		_, types := requestedDeviceTypes(pod)
		return allocated || !types[nvidia.NvidiaGPUDevice]
	})
	slices.SortFunc(pods, func(a, b *corev1.Pod) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	return pods
}

// matchReservations gives as many reservations as possible a pod of their own.
// candidates lists the pods of each reservation, the result holds the
// reservation of each pod, or -1.
func matchReservations(candidates [][]int, pods int) []int {
	matched := slices.Repeat([]int{-1}, pods)
	var assign func(i int, seen []bool) bool
	assign = func(i int, seen []bool) bool {
		for _, j := range candidates[i] {
			if seen[j] {
				continue
			}
			seen[j] = true
			if matched[j] < 0 || assign(matched[j], seen) {
				matched[j] = i
				return true
			}
		}
		return false
	}
	for i := range candidates {
		assign(i, make([]bool, pods))
	}
	return matched
}

func without(podsInfo []*device.PodInfo, gone map[k8stypes.UID]struct{}) []*device.PodInfo {
	return slices.DeleteFunc(slices.Clone(podsInfo), func(pi *device.PodInfo) bool {
		_, ok := gone[pi.UID]
		return ok
	})
}

// syncReservations writes the phase of every reservation that changed. Only
// the leader does, once it has registered the devices of the nodes: without
// them nothing fits, and Released is final.
func (s *Scheduler) syncReservations() {
	// Every replica records deletions, so every replica forgets them.
	s.deletedOwners.Prune(time.Now())
	if !s.leaderManager.IsLeader() || !s.synced.Load() {
		return
	}
	s.allocLock.Lock()
	changed := map[*gpuReservation]gpuReservationStatus{}
	var counted []*gpuReservation
	podsInfo := s.podManager.ListPodsInfo()
	for _, r := range s.activeReservations() {
		if reason := s.reservationOver(r, podsInfo); reason != "" {
			changed[r] = gpuReservationStatus{Phase: reservationReleased, Message: reason}
			continue
		}
		// An owner between Filter and Bind has the devices already. Binding ends
		// the reservation, a failure brings it back here.
		if r.Status.Phase != reservationHeld && !r.Consumed(podsInfo) {
			if reason := s.reservationMisfit(r, counted); reason != "" {
				changed[r] = gpuReservationStatus{Phase: reservationReleased, Message: reason}
				continue
			}
			changed[r] = gpuReservationStatus{Phase: reservationHeld}
		}
		counted = append(counted, r)
	}
	s.allocLock.Unlock()

	for r, status := range changed {
		// With the version, a replica that lost the lead cannot overwrite the
		// status of the new leader.
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"resourceVersion": r.ResourceVersion}, "status": status})
		if err != nil {
			klog.ErrorS(err, "Failed to encode the status of a GPU reservation")
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err = s.dynamicClient.Resource(gpuReservations).Namespace(r.Namespace).Patch(ctx, r.Name, k8stypes.MergePatchType, patch, metav1.PatchOptions{}, "status")
		cancel()
		if err != nil {
			// The next run tries again.
			klog.ErrorS(err, "Failed to update a GPU reservation", "reservation", klog.KRef(r.Namespace, r.Name))
			continue
		}
		klog.InfoS("Updated a GPU reservation", "reservation", klog.KRef(r.Namespace, r.Name), "phase", status.Phase, "message", status.Message)
		s.recordReservationPhaseEvent(r, status)
	}
}

// ownerDeleted reports whether the pod that the reservation names is gone.
func (s *Scheduler) ownerDeleted(r *gpuReservation) bool {
	return r.Spec.PodUID != "" && s.deletedOwners.Has(r.Spec.PodUID)
}

// reservationOver returns why the reservation is not needed any more, or "".
func (s *Scheduler) reservationOver(r *gpuReservation, podsInfo []*device.PodInfo) string {
	if r.Expired() {
		return "the time limit has passed"
	}
	if s.ownerDeleted(r) {
		return fmt.Sprintf("pod %s was deleted", r.Spec.PodUID)
	}
	if err := r.SelectorError(); err != nil {
		return fmt.Sprintf("the podSelector selects no pod: %v", err)
	}
	pods, err := s.podLister.Pods(r.Namespace).List(labels.Everything())
	if err != nil {
		return ""
	}
	for _, pod := range pods {
		if pod.Spec.NodeName == "" || !r.Owns(pod) {
			continue
		}
		if r.Spec.PodUID != "" {
			return fmt.Sprintf("pod %s runs on node %s", pod.Name, pod.Spec.NodeName)
		}
		if pod.Spec.NodeName != r.Spec.NodeName {
			continue
		}
		var devs device.PodDevices
		if idx := slices.IndexFunc(podsInfo, func(pi *device.PodInfo) bool { return pi.UID == pod.UID }); idx >= 0 {
			devs = podsInfo[idx].Devices
		} else if decoded, err := device.DecodePodDevices(device.SupportDevices, pod.Annotations); err == nil {
			devs = decoded
		}
		if r.UsesReservedDevices(pod.Spec.NodeName, devs) {
			return fmt.Sprintf("pod %s runs on node %s", pod.Name, pod.Spec.NodeName)
		}
	}
	return ""
}

// reservationMisfit returns why the devices cannot be held next to the pods and
// the reservations counted before, or "". The pods it takes over count as gone.
// Callers hold allocLock.
func (s *Scheduler) reservationMisfit(r *gpuReservation, counted []*gpuReservation) string {
	nodes := []string{r.Spec.NodeName}
	podsInfo := s.podManager.ListPodsInfoForNodes(&nodes)
	entries := slices.Clone(podsInfo)
	own := r.Claim()
	entries = append(entries, reservation.Entries([]gpuClaim{own}, nil)...)
	gone := map[k8stypes.UID]struct{}{}
	for _, uid := range r.Spec.TakesOver {
		gone[uid] = struct{}{}
	}
	// Another reservation may take over the same pods, their share is there once.
	staying := without(podsInfo, gone)
	all := s.podManager.ListPodsInfo()
	beside := []*gpuReservation{r}
	var others []gpuClaim
	for _, other := range counted {
		if !other.Consumed(all) {
			others = append(others, other.Claim())
			beside = append(beside, other)
		}
	}
	entries = append(entries, reservation.Entries(others, staying)...)
	entries = append(entries, s.nominatedBeside(own.Pod, beside)...)
	usage, _, failed, err := s.nodesUsageFrom(&nodes, own.Pod, entries, gone)
	if err != nil {
		return err.Error()
	}
	node, ok := (*usage)[r.Spec.NodeName]
	if !ok {
		return fmt.Sprintf("node %s: %s", r.Spec.NodeName, failed[r.Spec.NodeName])
	}
	var cordoned map[string]struct{}
	if liveNode := s.currentNode(r.Spec.NodeName, node.Node); liveNode != nil {
		cordoned = common.CordonedDevices(liveNode.Annotations)
	}
	return r.Misfit(node, cordoned)
}
