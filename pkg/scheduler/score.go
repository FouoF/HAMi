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
package scheduler

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/awsneuron"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func viewStatus(usage NodeUsage) {
	// Check the level first: the arguments are built even when the line is
	// not written, and this runs for every device of every node in Filter.
	klogV := klog.V(5)
	if !klogV.Enabled() {
		return
	}
	klogV.Info("devices status")
	for _, val := range usage.Devices.DeviceLists {
		klogV.InfoS("device status", "device id", val.Device.ID, "device detail", val)
	}
}

func resolveNodeSchedulerPolicy(task *corev1.Pod) string {
	return policy.ResolveNodeSchedulerPolicy(task)
}

// resolvePreferredSchedulingTerm returns the pod's preferred nodeAffinity
// terms, or nil when the pod declares none. Required terms are not returned:
// kube-scheduler already enforces them before calling the extender.
func resolvePreferredSchedulingTerm(task *corev1.Pod) []corev1.PreferredSchedulingTerm {
	if task.Spec.Affinity == nil || task.Spec.Affinity.NodeAffinity == nil {
		return nil
	}
	return task.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution
}

// resolvePreferredNodeAffinity parses the pod's preferred nodeAffinity once per
// scheduling request. It returns nil when --node-affinity-score-weight is 0 or
// the pod has no usable preferred term, so scoreNode skips the bonus at no
// cost. Malformed terms are logged and dropped; the remaining valid terms are
// still returned.
//
// It is a separate function so calcScoreWithOptions assigns the result exactly
// once. A variable that is reassigned after its declaration is captured by
// reference in the per-node goroutine closure and escapes to the heap, which
// costs one allocation per call even when the feature is off.
func resolvePreferredNodeAffinity(task *corev1.Pod) *policy.PreferredNodeAffinity {
	if config.NodeAffinityScoreWeight == 0 {
		return nil
	}
	terms := resolvePreferredSchedulingTerm(task)
	if len(terms) == 0 {
		return nil
	}
	parsed, err := policy.NewPreferredNodeAffinity(terms)
	if err != nil {
		klog.Warningf("ignoring invalid preferred nodeAffinity terms on pod %s/%s: %v", task.Namespace, task.Name, err)
	}
	return parsed
}

// applyTaintTolerationScore penalizes candidate nodes for the PreferNoSchedule
// taints the pod does not tolerate. It runs after every node is scored because
// the penalty is normalized by the highest untolerated count among the nodes
// that fit, the same way kube-scheduler's TaintToleration plugin normalizes.
// Taints are read from the informer's copy of the node, so `kubectl taint`
// takes effect without waiting for a device handshake. It does nothing when
// --taint-toleration-score-weight is 0.
func (s *Scheduler) applyTaintTolerationScore(res *policy.NodeScoreList, task *corev1.Pod) {
	weight := config.TaintTolerationScoreWeight
	if weight == 0 || len(res.NodeList) == 0 {
		return
	}
	tolerations := policy.PreferNoScheduleTolerations(task.Spec.Tolerations)
	counts := make([]int, len(res.NodeList))
	maxCount := 0
	for i, ns := range res.NodeList {
		counts[i] = policy.CountIntolerablePreferNoScheduleTaints(s.currentNode(ns.NodeID, ns.Node), tolerations)
		maxCount = max(maxCount, counts[i])
	}
	if maxCount == 0 {
		return
	}
	for i, ns := range res.NodeList {
		ns.AddTaintTolerationScore(counts[i], maxCount, res.Policy, weight)
	}
}

// currentNode returns the informer's copy of the node, whose labels track
// `kubectl label` immediately, and falls back to the cached copy otherwise.
func (s *Scheduler) currentNode(nodeID string, cached *corev1.Node) *corev1.Node {
	if s.nodeLister == nil {
		return cached
	}
	if n, err := s.nodeLister.Get(nodeID); err == nil {
		return n
	}
	return cached
}

type nodeScoreResult struct {
	score  *policy.NodeScore
	reason string
	err    error
}

func (s *Scheduler) scoreNode(nodeID string, node *NodeUsage, resourceReqs device.PodDeviceRequests, task *corev1.Pod, userNodePolicy string, pref *policy.PreferredNodeAffinity, weights util.DeviceScoringWeights) nodeScoreResult {
	viewStatus(*node)

	nodeInfo := node.NodeInfo
	if nodeInfo == nil {
		var err error
		nodeInfo, err = s.GetNode(nodeID)
		if err != nil {
			klog.ErrorS(err, "Failed to get node", "nodeID", nodeID)
			return nodeScoreResult{reason: fmt.Sprintf("failed to fetch node info: %v", err), err: err}
		}
	}

	plan, reason := allocator.Allocate(node, device.NewSchedulingContext(task, nodeInfo, nil), resourceReqs, weights)
	if plan == nil {
		return nodeScoreResult{reason: reason}
	}
	if cores := allocator.NeuronReservedCores(task, plan.Devices[awsneuron.AWSNeuronDevice]); cores > 0 &&
		!s.quotaManager.FitQuotaForPod(task, 0, cores, awsneuron.AWSNeuronDevice) {
		return nodeScoreResult{reason: common.GenReason(map[string]int{common.ResourceQuotaNotFit: 1}, 1)}
	}

	score := allocator.Score(nodeID, node, plan.Devices, userNodePolicy)
	plan.Apply(node)
	if pref != nil {
		score.Node = s.currentNode(nodeID, node.Node)
	}
	score.AddNodeAffinityScore(pref, userNodePolicy, config.NodeAffinityScoreWeight)
	klog.V(4).InfoS(common.NodeFitPod, "pod", klog.KObj(task), "node", nodeID, "score", score.Score)

	return nodeScoreResult{score: score}
}

func (s *Scheduler) recordFilteringFailures(task *corev1.Pod, failureReason map[string][]string) {
	for reasonType, failureNodes := range failureReason {
		sort.Strings(failureNodes)
		reason := fmt.Errorf("%d nodes %s(%s)", len(failureNodes), reasonType, strings.Join(failureNodes, ","))
		s.recordScheduleFilterResultEvent(task, EventReasonFilteringFailed, "", reason)
	}
}

func (s *Scheduler) calcScore(nodes *map[string]*NodeUsage, resourceReqs device.PodDeviceRequests, task *corev1.Pod, failedNodes map[string]string) (*policy.NodeScoreList, error) {
	return s.calcScoreWithOptions(nodes, resourceReqs, task, failedNodes, true, false)
}

func (s *Scheduler) calcScoreWithOptions(nodes *map[string]*NodeUsage, resourceReqs device.PodDeviceRequests, task *corev1.Pod, failedNodes map[string]string, recordEvents bool, detailedFailureReason bool) (*policy.NodeScoreList, error) {
	return s.calcScoreFiltered(nodes, resourceReqs, task, failedNodes, recordEvents, detailedFailureReason, false)
}

func (s *Scheduler) calcScoreFiltered(nodes *map[string]*NodeUsage, resourceReqs device.PodDeviceRequests, task *corev1.Pod, failedNodes map[string]string, recordEvents bool, detailedFailureReason bool, skipHardTopology bool) (*policy.NodeScoreList, error) {
	return s.calcScoreFilteredView(nodes, resourceReqs, task, failedNodes, recordEvents, detailedFailureReason, skipHardTopology, nil)
}

func (s *Scheduler) calcScoreFilteredView(nodes *map[string]*NodeUsage, resourceReqs device.PodDeviceRequests, task *corev1.Pod, failedNodes map[string]string, recordEvents bool, detailedFailureReason bool, skipHardTopology bool, view *topologyView) (*policy.NodeScoreList, error) {
	deviceScoringWeights, err := util.GetDeviceScoringWeightsByPod(task)
	if err != nil {
		return nil, err
	}

	pref := resolvePreferredNodeAffinity(task)
	userNodePolicy := resolveNodeSchedulerPolicy(task)
	res := policy.NodeScoreList{
		Policy:   userNodePolicy,
		NodeList: make([]*policy.NodeScore, 0),
	}

	failureReason := make(map[string][]string)
	superpodCtx := s.prepareSuperpodContext(task, userNodePolicy)
	// Only a pod under the superpod policy needs the list of nodes offered to
	// the filter, so other pods do not pay for it.
	var candidates []string
	if superpodCtx != nil {
		candidates = slices.Collect(maps.Keys(*nodes))
	}
	if err := s.applySuperpodFilter(superpodCtx, task, nodes, failedNodes); err != nil {
		return nil, err
	}
	// The superpod filter rejects nodes before scoreNode runs, so add its
	// reasons here to have them in the FilteringFailed event too.
	for _, nodeID := range candidates {
		if _, kept := (*nodes)[nodeID]; kept {
			continue
		}
		for reasonType := range common.ParseReason(failedNodes[nodeID]) {
			failureReason[reasonType] = append(failureReason[reasonType], nodeID)
		}
	}
	if superpodCtx != nil {
		res.SuperpodTotal = superpodCtx.totalPods
	}

	var topoPlan *topologyPlan
	if !skipHardTopology {
		// Soft/hard topology rules for this pod. The plan is nil, and both calls
		// then do nothing, unless the pod opted in and belongs to a group.
		if view == nil {
			view = s.topologySnapshot()
		}
		topoPlan = s.topologyPlanForView(task, view)
		s.applyTopologyFilter(topoPlan, task, nodes, failedNodes, recordEvents)
		// claimLease is separate from recordEvents inside the gang filter. Live
		// Filter is currently the only caller with recordEvents=true; simulation
		// and preemption keep both false so they never write Domain Lease claims.
		if err := s.applyTopologyGangFilter(topoPlan, task, resourceReqs, nodes, failedNodes, recordEvents, recordEvents); err != nil {
			// Waiting for gang members is retryable. Returning it here keeps the
			// candidate nodes out of FailedNodes.
			return nil, err
		}
		s.applyTopologyGangHoldView(task, nodes, failedNodes, recordEvents, view)
	}

	wg := sync.WaitGroup{}
	fitNodesMutex := sync.Mutex{}
	failedNodesMutex := sync.Mutex{}
	errCh := make(chan error, len(*nodes))

	for nodeID, node := range *nodes {
		wg.Add(1)
		go func(nodeID string, node *NodeUsage) {
			defer wg.Done()

			result := s.scoreNode(nodeID, node, resourceReqs, task, userNodePolicy, pref, deviceScoringWeights)

			switch {
			case result.err != nil:
				failedNodesMutex.Lock()
				failedNodes[nodeID] = result.reason
				failedNodesMutex.Unlock()
				errCh <- result.err

			case result.score == nil:
				failedNodesMutex.Lock()
				failedNodes[nodeID] = result.reason
				for reasonType := range common.ParseReason(result.reason) {
					failureReason[reasonType] = append(failureReason[reasonType], nodeID)
				}
				failedNodesMutex.Unlock()

			default:
				if superpodCtx != nil {
					currentNode := s.currentNode(nodeID, node.Node)
					previousScore := result.score.Score
					result.score.Score = applySuperpodRackBoost(superpodCtx, currentNode, nodeID, result.score.Score, userNodePolicy)
					result.score.Breakdown.RackBoost += (result.score.Score - previousScore)
				}
				fitNodesMutex.Lock()
				res.NodeList = append(res.NodeList, result.score)
				fitNodesMutex.Unlock()
			}
		}(nodeID, node)
	}
	wg.Wait()
	close(errCh)

	s.applyTaintTolerationScore(&res, task)
	s.applyTopologyScore(topoPlan, task, &res)

	if recordEvents {
		for _, ns := range res.NodeList {
			klog.V(4).InfoS("node score breakdown",
				"pod", klog.KObj(task),
				"node", ns.NodeID,
				"policy", res.Policy,
				"score", ns.Score,
				"usage", ns.Breakdown.Usage,
				"device", ns.Breakdown.Device,
				"nodeAffinity", ns.Breakdown.NodeAffinity,
				"rackBoost", ns.Breakdown.RackBoost,
				"taintToleration", ns.Breakdown.TaintToleration,
				"topology", ns.Breakdown.Topology,
			)
		}
		if len(res.NodeList) == 0 {
			s.recordFilteringFailures(task, failureReason)
		}
	}

	var errorsSlice []error
	for e := range errCh {
		errorsSlice = append(errorsSlice, e)
	}
	return &res, utilerrors.NewAggregate(errorsSlice)
}
