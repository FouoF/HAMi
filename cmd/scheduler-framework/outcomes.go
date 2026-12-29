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

package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/monitoring"
)

// Observe the complete post-filter calls. A separate PostFilter plugin would
// miss successes because the framework stops at the first successful plugin.
type observedProfile struct {
	framework.Framework
	outcomes      *metrics.SchedulerOutcomeMetrics
	single, group bool
}

func observeProfile(sched *scheduler.Scheduler, name string, outcomes *metrics.SchedulerOutcomeMetrics, enabled bool) error {
	profile := sched.Profiles[name]
	if profile == nil {
		return fmt.Errorf("missing HAMi profile %q", name)
	}
	plugins := profile.ListPlugins()
	observer := &observedProfile{Framework: profile, outcomes: outcomes}
	for _, pl := range plugins.PostFilter.Enabled {
		if pl.Name == names.DefaultPreemption {
			observer.single = enabled
		}
	}
	observer.group = enabled && slices.ContainsFunc(profile.PodGroupPostFilterPlugins(), func(p fwk.PodGroupPostFilterPlugin) bool { return p.Name() == names.DefaultPreemption })
	sched.Profiles[name] = observer
	// The single-pod algorithm also runs during group simulations. Those
	// outcomes are counted only when the group fails or commits its members.
	schedule := sched.SchedulePod
	sched.SchedulePod = func(ctx context.Context, f framework.Framework, state fwk.CycleState, info *framework.QueuedPodInfo) (scheduler.ScheduleResult, error) {
		result, err := schedule(ctx, f, state, info)
		if err != nil && !state.IsPodGroupSchedulingCycle() && info.Pod.Spec.SchedulerName == name {
			reason := metrics.FailureReasonInternal
			if _, ok := errors.AsType[*framework.FitError](err); ok || errors.Is(err, scheduler.ErrNoNodesAvailable) {
				reason = metrics.FailureReasonNoFit
			}
			observer.failedFilters([]*corev1.Pod{info.Pod}, reason)
		}
		return result, err
	}
	return nil
}

func podDeviceType(pod *corev1.Pod) string {
	requests, err := device.Resourcereqs(pod)
	if err != nil {
		return "unknown"
	}
	return monitoring.RequestType(requests)
}

func (p *observedProfile) failedFilters(pods []*corev1.Pod, reason metrics.SchedulerFailureReason) string {
	vendor := ""
	for _, pod := range pods {
		kind := podDeviceType(pod)
		if kind == "unknown" {
			continue
		}
		p.outcomes.ObserveAllocationFailure("filter", kind, reason)
		if vendor == "" {
			vendor = kind
		} else if vendor != kind {
			vendor = "mixed"
		}
	}
	return vendor
}

func (p *observedProfile) observePreemption(vendor string, d time.Duration, st *fwk.Status) {
	if vendor == "" || vendor == "unknown" {
		return
	}
	p.outcomes.ObservePreemptionDuration(vendor, d.Seconds())
	switch {
	case st.IsSuccess():
		p.outcomes.ObservePreemption(vendor)
	case st.IsRejected():
		p.outcomes.ObservePreemptionFailure(vendor, metrics.FailureReasonNoFit)
	default:
		p.outcomes.ObservePreemptionFailure(vendor, metrics.FailureReasonInternal)
	}
}

func (p *observedProfile) RunPostFilterPlugins(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, nodes fwk.NodeToStatusReader) (*fwk.PostFilterResult, *fwk.Status) {
	start := time.Now()
	result, st := p.Framework.RunPostFilterPlugins(ctx, state, pod, nodes)
	elapsed := time.Since(start)
	if p.single && !state.ShouldSkipAllPostFilterPlugins() {
		p.observePreemption(podDeviceType(pod), elapsed, st)
	}
	return result, st
}

func (p *observedProfile) RunPodGroupPostFilterPlugins(ctx context.Context, state *framework.CycleState, group fwk.PodGroupInfo, schedule fwk.PodGroupSchedulingFunc) (*fwk.PodGroupPostFilterResult, *fwk.Status) {
	vendor := p.failedFilters(group.GetAllUnscheduledPods(), metrics.FailureReasonNoFit)
	start := time.Now()
	result, st := p.Framework.RunPodGroupPostFilterPlugins(ctx, state, group, schedule)
	if p.group {
		p.observePreemption(vendor, time.Since(start), st)
	}
	return result, st
}
