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
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/events"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/validation"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"sigs.k8s.io/yaml"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/plugins/devicescheduling"
	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
	"github.com/Project-HAMi/HAMi/pkg/util/nodelock"
)

// Run the upstream scheduling loop and DefaultBinder against a fake API.
// Intercept the binding subresource to inspect the state seen by kubelet.
func TestDeviceBinding(t *testing.T) { runBinding(t, false, false) }

func TestDevicePreemption(t *testing.T) { runBinding(t, false, true) }

func TestPodGroupBinding(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload: true, features.TopologyAwareWorkloadScheduling: true,
	})
	runBinding(t, true, false)
}

func TestPodGroupPreemption(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload: true, features.TopologyAwareWorkloadScheduling: true,
	})
	runBinding(t, true, true)
}

func TestQuotaIncreaseReactivatesPod(t *testing.T) {
	runBindingCase(t, false, false, &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "default", UID: "quota", ResourceVersion: "1"},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{"limits.nvidia.com/gpumem": resource.MustParse("4096")}},
	})
}

func runBinding(t *testing.T, gang, preempt bool) {
	t.Helper()
	runBindingCase(t, gang, preempt, nil)
}

func runBindingCase(t *testing.T, gang, preempt bool, quota *corev1.ResourceQuota) {
	device.NewQuotaManager().Reset()
	t.Cleanup(device.NewQuotaManager().Reset)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const schedulerName = "hami-scheduler"
	const gpu = "nvidia.com/gpu"
	cfg := config.Config{NvidiaConfig: nvidia.NvidiaConfig{ResourceCountName: gpu, ResourceMemoryName: "nvidia.com/gpumem", ResourceCoreName: "nvidia.com/gpucores", DefaultGPUNum: 1}}
	if err := config.InitDevicesWithConfig(&cfg); err != nil {
		t.Fatal(err)
	}
	card := &device.DeviceInfo{ID: "GPU-0", Type: "NVIDIA-A100", DeviceVendor: nvidia.NvidiaGPUDevice, Count: 4, Devcore: 100, Devmem: 8192, Health: true, Mode: "hami-core"}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", ResourceVersion: "1", Annotations: map[string]string{nvidia.RegisterAnnos: device.MarshalNodeDevices([]*device.DeviceInfo{card})}}, Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{gpu: resource.MustParse("4"), corev1.ResourcePods: resource.MustParse("100")}}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default", UID: "pod-1", ResourceVersion: "2"}, Spec: corev1.PodSpec{SchedulerName: schedulerName, Containers: []corev1.Container{{Name: "app", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{gpu: resource.MustParse("1")}}}}}}
	objects := []runtime.Object{node, pod}
	if quota != nil {
		pod.Spec.Containers[0].Resources.Limits["nvidia.com/gpumem"] = resource.MustParse("8192")
		objects = append(objects, quota)
	}
	expected := map[string]string{"job": "node"}
	nodes := []string{node.Name}
	if preempt {
		high := int32(100)
		pod.Spec.Priority = &high
		card.Count = 1
		node.Annotations[nvidia.RegisterAnnos] = device.MarshalNodeDevices([]*device.DeviceInfo{card})
	}
	if gang {
		group := "workers"
		pod.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: &group}
		pod.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "2"}
		other := pod.DeepCopy()
		other.Name, other.UID = "peer", "pod-2"
		other.Spec.NodeSelector = map[string]string{"dedicated": "peer"}
		node.Labels = map[string]string{"dedicated": "peer"}
		card.Count = 1
		node.Annotations[nvidia.RegisterAnnos] = device.MarshalNodeDevices([]*device.DeviceInfo{card})
		second := node.DeepCopy()
		second.Name = "second"
		second.Labels = nil
		card.ID = "GPU-1"
		second.Annotations[nvidia.RegisterAnnos] = device.MarshalNodeDevices([]*device.DeviceInfo{card})
		pg := &schedulingv1beta1.PodGroup{ObjectMeta: metav1.ObjectMeta{Name: group, Namespace: "default", UID: "pg"}, Spec: schedulingv1beta1.PodGroupSpec{SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 2}}}}
		objects = append(objects, other, second, pg)
		pg.Spec.Priority = pod.Spec.Priority
		nodes = append(nodes, second.Name)
		expected = map[string]string{"job": "second", "peer": "node"}
	}
	if preempt {
		for i, n := range nodes {
			low := pod.DeepCopy()
			low.Spec.NodeName, low.Spec.SchedulingGroup, low.Spec.Priority = n, nil, nil
			low.Name = "low-" + n
			low.UID = k8stypes.UID(low.Name)
			low.Annotations = map[string]string{nvidia.AllocatedDevicesAnnotation: device.EncodePodSingleDevice(device.PodSingleDevice{{{UUID: fmt.Sprintf("GPU-%d", i), Type: nvidia.NvidiaGPUDevice, Usedmem: 8192, Usedcores: 100}}})}
			objects = append(objects, low)
		}
	}
	cs := fake.NewClientset(objects...)
	client.KubeClient = cs
	bound := make(chan error, len(expected))
	cs.PrependReactor("create", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "binding" {
			return false, nil, nil
		}
		create, ok := action.(clienttesting.CreateAction)
		if !ok {
			return true, nil, fmt.Errorf("unexpected action %T", action)
		}
		binding, ok := create.GetObject().(*corev1.Binding)
		if !ok {
			return true, nil, fmt.Errorf("unexpected bind payload %T", create.GetObject())
		}
		want := expected[binding.Name]
		if binding.Target.Name != want {
			err := fmt.Errorf("binding %s to %s, want %s", binding.Name, binding.Target.Name, want)
			bound <- err
			return true, nil, err
		}
		gpuID := "GPU-0"
		if want == "second" {
			gpuID = "GPU-1"
		}
		obj, err := cs.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), "default", binding.Name)
		if err != nil {
			bound <- err
			return true, nil, err
		}
		current, ok := obj.(*corev1.Pod)
		if !ok {
			return true, nil, fmt.Errorf("unexpected pod %T", obj)
		}
		obj, err = cs.Tracker().Get(corev1.SchemeGroupVersion.WithResource("nodes"), "", want)
		if err != nil {
			bound <- err
			return true, nil, err
		}
		target, ok := obj.(*corev1.Node)
		if !ok {
			return true, nil, fmt.Errorf("unexpected node %T", obj)
		}
		if target.Annotations[nodelock.NodeLockKey] == "" || current.Annotations[util.DeviceBindPhase] != util.DeviceBindAllocating || current.Annotations[util.AssignedNodeAnnotations] != want || current.Annotations[util.AllocationIDAnnotation] == "" {
			err = fmt.Errorf("incomplete delivery: node=%v pod=%v", target.Annotations, current.Annotations)
		} else if raw, decodeErr := device.DecodePodDevices(device.SupportDevices, current.Annotations); decodeErr != nil || len(raw[nvidia.NvidiaGPUDevice]) == 0 || len(raw[nvidia.NvidiaGPUDevice][0]) != 1 || raw[nvidia.NvidiaGPUDevice][0][0].UUID != gpuID {
			err = fmt.Errorf("invalid allocation: %v (%v)", raw, decodeErr)
		}
		bound <- err
		return true, nil, err
	})
	factory := scheduler.NewInformerFactory(cs, 0, nil)
	var active *devicescheduling.Plugin
	reg := frameworkruntime.Registry{devicescheduling.Name: func(c context.Context, _ runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
		p, err := devicescheduling.NewWithHandle(c, h, groupVictims, devicescheduling.DefaultPlacementLimits())
		if err != nil {
			return nil, err
		}
		active = p
		p.EnablePreemption(preempt)
		return p, nil
	}}
	profile := schedulerapi.KubeSchedulerProfile{SchedulerName: schedulerName, Plugins: &schedulerapi.Plugins{MultiPoint: schedulerapi.PluginSet{Enabled: []schedulerapi.Plugin{{Name: "PrioritySort"}, {Name: devicescheduling.Name, Weight: 1}, {Name: "DefaultBinder"}}}}}
	if gang {
		profile.Plugins.MultiPoint.Enabled = append(profile.Plugins.MultiPoint.Enabled, schedulerapi.Plugin{Name: "GangScheduling"}, schedulerapi.Plugin{Name: "NodeAffinity", Weight: 1})
		profile.PluginConfig = []schedulerapi.PluginConfig{{Name: "NodeAffinity", Args: &schedulerapi.NodeAffinityArgs{}}}
	}
	if gang && preempt {
		// Like the default profile, run DRA before DefaultPreemption even
		// for Device Plugin pods. Its PodGroupPostFilter needs PreFilter state.
		profile.Plugins.MultiPoint.Enabled = append(profile.Plugins.MultiPoint.Enabled, schedulerapi.Plugin{Name: "DynamicResources", Weight: 2})
		profile.PluginConfig = append(profile.PluginConfig, schedulerapi.PluginConfig{Name: "DynamicResources", Args: &schedulerapi.DynamicResourcesArgs{}})
	}
	if preempt {
		profile.Plugins.MultiPoint.Enabled = append(profile.Plugins.MultiPoint.Enabled, schedulerapi.Plugin{Name: "DefaultPreemption"})
		profile.PluginConfig = append(profile.PluginConfig, schedulerapi.PluginConfig{Name: "DefaultPreemption", Args: &schedulerapi.DefaultPreemptionArgs{MinCandidateNodesPercentage: 10, MinCandidateNodesAbsolute: 1}})
	}
	recorder := events.NewFakeRecorder(20)
	sched, err := scheduler.New(ctx, cs, factory, nil, func(string) events.EventRecorderLogger { return recorder }, scheduler.WithProfiles(profile), scheduler.WithFrameworkOutOfTreeRegistry(reg))
	if err != nil {
		t.Fatal(err)
	}
	if err := observeProfile(sched, schedulerName, active.GetAllocationMetrics(), preempt); err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	defer func() { cancel(); factory.Shutdown() }()
	if err := factory.WaitForCacheSyncWithContext(ctx).AsError(); err != nil {
		t.Fatal(err)
	}
	if err := sched.WaitForHandlersSync(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); sched.Run(ctx) }()
	defer func() { cancel(); <-done }()
	remaining := len(expected)
	raised := false
	for remaining > 0 {
		select {
		case err := <-bound:
			if err != nil {
				t.Fatal(err)
			}
			remaining--
		case msg := <-recorder.Events:
			t.Log(msg)
			// No Pod or Node update to rescue a missed quota notification.
			if quota != nil && !raised && strings.Contains(msg, "ResourceQuotaNotFit") {
				larger := quota.DeepCopy()
				larger.ResourceVersion = "2"
				larger.Spec.Hard["limits.nvidia.com/gpumem"] = resource.MustParse("8192")
				if _, err := cs.CoreV1().ResourceQuotas(quota.Namespace).Update(ctx, larger, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				raised = true
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if preempt {
		for _, n := range nodes {
			name := "low-" + n
			if _, err := cs.CoreV1().Pods("default").Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("expected victim %s to be deleted, got %v", name, err)
			}
		}
	}
	if quota != nil && !raised {
		t.Fatal("bound before quota was increased")
	}
	// Complete device delivery after the fake binding subresource returns.
	for name, target := range expected {
		pods := cs.CoreV1().Pods("default")
		current, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		current.Spec.NodeName = target
		current.Annotations[util.DeviceBindPhase] = util.DeviceBindSuccess
		if _, err := pods.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	regMetrics := active.Registry(false)
	counts := map[string]float64{}
	err = wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 3*time.Second, true, func(context.Context) (bool, error) {
		families, err := regMetrics.Gather()
		if err != nil {
			return false, err
		}
		clear(counts)
		for _, family := range families {
			if !strings.HasPrefix(family.GetName(), "hami_scheduler_") {
				continue
			}
			for _, m := range family.Metric {
				labels := map[string]string{}
				for _, label := range m.Label {
					labels[label.GetName()] = label.GetValue()
				}
				if labels["device_type"] != nvidia.NvidiaGPUDevice {
					continue
				}
				key := family.GetName() + "/" + labels["phase"]
				counts[key] += m.GetCounter().GetValue() + float64(m.GetHistogram().GetSampleCount())
			}
		}
		return counts["hami_scheduler_allocations_total/allocate"] >= float64(len(expected)), nil
	})
	if err != nil {
		t.Fatalf("waiting for allocation metrics: %v %v", err, counts)
	}
	want := float64(len(expected))
	preemptions := float64(0)
	if preempt {
		preemptions = 1
	}
	filterFailures := preemptions * want
	if raised {
		filterFailures++
	}
	for key, value := range map[string]float64{
		"hami_scheduler_allocations_total/allocate":        want,
		"hami_scheduler_allocations_total/bind":            want,
		"hami_scheduler_allocations_total/filter":          want,
		"hami_scheduler_allocation_duration_seconds/":      want,
		"hami_scheduler_preemptions_total/preempt":         preemptions,
		"hami_scheduler_preemption_failures_total/preempt": 0,
		"hami_scheduler_preemption_duration_seconds/":      preemptions,
		"hami_scheduler_allocation_failures_total/filter":  filterFailures,
	} {
		if counts[key] != value {
			t.Errorf("%s got %v want %v", key, counts[key], value)
		}
	}

}

func TestChartProfile(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm unavailable")
	}
	output, err := exec.CommandContext(t.Context(), helm, "template", "hami", "../../charts/hami", "--kube-version", "1.38.0", "--set", "scheduler.mode=framework", "--show-only", "templates/scheduler/configmap.yaml").Output()
	if err != nil {
		t.Fatal(err)
	}
	var cm corev1.ConfigMap
	if err := yaml.Unmarshal(output, &cm); err != nil {
		t.Fatal(err)
	}
	obj, _, err := scheme.Codecs.UniversalDecoder().Decode([]byte(cm.Data["config.yaml"]), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg, ok := obj.(*schedulerapi.KubeSchedulerConfiguration)
	if !ok {
		t.Fatalf("unexpected configuration %T", obj)
	}
	if err := validation.ValidateKubeSchedulerConfiguration(cfg); err != nil {
		t.Fatal(err)
	}
	if !cfg.DelayCacheUntilActive || len(cfg.Extenders) != 0 || len(cfg.Profiles) != 1 {
		t.Fatalf("unexpected scheduler profile")
	}
	profile := cfg.Profiles[0]
	if !slices.ContainsFunc(profile.Plugins.MultiPoint.Enabled, func(p schedulerapi.Plugin) bool { return p.Name == devicescheduling.Name && p.Weight > 0 }) {
		t.Fatal("missing device plugin")
	}
	for _, plugin := range profile.PluginConfig {
		if fit, ok := plugin.Args.(*schedulerapi.NodeResourcesFitArgs); ok && slices.Contains(fit.IgnoredResources, "nvidia.com/gpu") && !slices.Contains(fit.IgnoredResources, "cpu") {
			return
		}
	}
	t.Fatal("unexpected NodeResourcesFit configuration")
}

func TestPreemptionFailures(t *testing.T) {
	observer := &observedProfile{outcomes: metrics.NewSchedulerOutcomeMetrics()}
	observer.observePreemption("unknown", time.Second, fwk.NewStatus(fwk.Error))
	observer.observePreemption("gpu", time.Second, fwk.NewStatus(fwk.Unschedulable))
	observer.observePreemption("gpu", time.Second, fwk.NewStatus(fwk.Error))
	reg := prometheus.NewRegistry()
	reg.MustRegister(observer.outcomes)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	failures := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "hami_scheduler_preemption_failures_total" {
			continue
		}
		for _, m := range f.Metric {
			for _, label := range m.Label {
				if label.GetName() == "failure_reason" {
					failures[label.GetValue()] += m.GetCounter().GetValue()
				}
			}
		}
	}
	if failures["internal"] != 1 || failures["no_fit"] != 1 {
		t.Fatalf("unexpected preemption failures: %v", failures)
	}
}
