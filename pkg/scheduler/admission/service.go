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

package admission

import (
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"

	"github.com/Project-HAMi/HAMi/pkg/util"
)

// UpdateLeaderLabel directs the admission Service to the active scheduler.
func UpdateLeaderLabel(lister corelisters.PodLister) {
	namespace, podName := os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME")
	if namespace == "" || podName == "" {
		return
	}
	pods := lister.Pods(namespace)
	self, err := pods.Get(podName)
	if err != nil {
		klog.V(4).InfoS("Scheduler pod not available in cache", "pod", klog.KRef(namespace, podName), "err", err)
		return
	}
	// A pod that is shutting down keeps running during its preStop sleep.
	// Without leader election it still sees itself as leader, so it must not
	// take the label back from its replacement.
	if util.IsPodTerminating(self) {
		return
	}
	const instanceLabel = "app.kubernetes.io/instance"
	schedulerSelector := labels.Set{util.HAMiComponentLabel: util.HAMiComponentScheduler}.AsSelector()
	instance := self.Labels[instanceLabel]
	schedulerPods, err := pods.List(schedulerSelector)
	if err != nil {
		klog.ErrorS(err, "Failed to list hami scheduler pods from lister",
			"namespace", os.Getenv("POD_NAMESPACE"),
			"selector", schedulerSelector.String(),
		)
		return
	}

	// The scheduler Service sends webhook calls to the pod labeled leader.
	// Label this pod first and only then demote the others, so the old leader
	// keeps getting traffic until this one can take it. If the patch fails,
	// leave the others alone and try again on the next round.
	if self.Labels[util.HAMiRoleLabel] != util.HAMiRoleLabelValueLeader {
		err := util.PatchPodLabels(
			namespace,
			podName,
			map[string]string{util.HAMiRoleLabel: util.HAMiRoleLabelValueLeader},
		)
		if err != nil {
			klog.ErrorS(err, "Failed to patch the leader label to hami scheduler pod",
				"namespace", namespace,
				"pod", podName,
			)
			return
		}
		klog.V(4).InfoS("Successfully patched leader label to hami scheduler pod",
			"namespace", namespace,
			"pod", podName,
		)
	}

	// The Service only sends traffic to ready pods. Until this pod is ready,
	// keep the old leader labeled so the webhook still has an endpoint.
	if !isPodReady(self) {
		klog.V(4).InfoS("Scheduler pod is not ready yet, keeping the other pods labeled",
			"namespace", namespace,
			"pod", podName,
		)
		return
	}

	for idx := range schedulerPods {
		pod := schedulerPods[idx]
		if pod.Name == podName || pod.Labels[instanceLabel] != instance {
			continue
		}
		if pod.Labels[util.HAMiRoleLabel] == util.HAMiRoleLabelValueFollower {
			continue
		}
		err := util.PatchPodLabels(
			pod.Namespace,
			pod.Name,
			map[string]string{util.HAMiRoleLabel: util.HAMiRoleLabelValueFollower},
		)
		if err != nil {
			klog.ErrorS(err, "Failed to patch leader label from pod",
				"namespace", pod.Namespace,
				"pod", pod.Name,
			)
		} else {
			klog.V(4).InfoS("Successfully patched follower label to hami scheduler pod",
				"namespace", pod.Namespace,
				"pod", pod.Name,
			)
		}
	}
}

func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}
