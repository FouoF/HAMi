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

	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/util"
)

// Each anchor emits only one plan, so an avoidable rejection by a native
// Filter can hide a feasible assignment for that anchor. Prune cheap, local
// constraints before choosing devices. This assumes the standard scheduler
// filters are enabled. It does not run plugins, mutate the shared snapshot,
// or simulate Reserve. Cross-node affinity, volumes and other plugin state
// still require framework evaluation and may invalidate every emitted plan.
type hostRequest struct {
	affinity         nodeaffinity.RequiredNodeAffinity
	milliCPU, memory int64
	ports            []corev1.ContainerPort
}

func newHostRequest(pod *corev1.Pod) hostRequest {
	req := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{})
	r := hostRequest{affinity: nodeaffinity.GetRequiredNodeAffinity(pod), milliCPU: req.Cpu().MilliValue(), memory: req.Memory().Value()}
	// Match NodePorts: only restartable init containers keep their ports.
	add := func(c *corev1.Container) {
		for _, port := range c.Ports {
			if port.HostPort > 0 {
				r.ports = append(r.ports, port)
			}
		}
	}
	for i := range pod.Spec.InitContainers {
		if c := &pod.Spec.InitContainers[i]; util.IsSidecarContainer(c) {
			add(c)
		}
	}
	for i := range pod.Spec.Containers {
		add(&pod.Spec.Containers[i])
	}
	return r
}

func (r *hostRequest) matches(ctx context.Context, pod *corev1.Pod, node *corev1.Node) (bool, error) {
	match, err := r.affinity.Match(node)
	if err != nil || !match {
		return false, err
	}
	_, blocked := corev1helpers.FindMatchingUntoleratedTaint(klog.FromContext(ctx), node.Spec.Taints, pod.Spec.Tolerations, func(t *corev1.Taint) bool {
		return t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute
	}, true)
	return !blocked, nil
}

// A trial starts from the framework's current view, including any victim
// removals. Keep sibling ports separate from the read-only NodeInfo map.
type hostCapacity struct {
	milliCPU, memory int64
	used, added      fwk.HostPortInfo
}

func availableHost(n fwk.NodeInfo) hostCapacity {
	a, used := n.GetAllocatable(), n.GetRequested()
	return hostCapacity{
		milliCPU: max(0, a.GetMilliCPU()-used.GetMilliCPU()),
		memory:   max(0, a.GetMemory()-used.GetMemory()),
		used:     n.GetUsedPorts(),
	}
}

func (c *hostCapacity) fits(r hostRequest) bool {
	if r.milliCPU > c.milliCPU || r.memory > c.memory {
		return false
	}
	for _, p := range r.ports {
		if c.used.CheckConflict(p.HostIP, string(p.Protocol), p.HostPort) || c.added.CheckConflict(p.HostIP, string(p.Protocol), p.HostPort) {
			return false
		}
	}
	return true
}

func (c *hostCapacity) consume(r hostRequest) {
	c.milliCPU -= r.milliCPU
	c.memory -= r.memory
	for _, p := range r.ports {
		if c.added == nil {
			c.added = make(fwk.HostPortInfo)
		}
		c.added.Add(p.HostIP, string(p.Protocol), p.HostPort)
	}
}
