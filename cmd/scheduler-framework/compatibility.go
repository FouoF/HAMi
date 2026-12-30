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
	"slices"
	"strings"
	"time"

	resourcev1 "k8s.io/api/resource/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/version"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/informers"
	resourceinformers "k8s.io/client-go/informers/resource/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/component-base/featuregate"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/cmd/kube-scheduler/app/options"
	"k8s.io/kubernetes/pkg/features"
)

// Read the connection settings before scheduler config defaulting selects
// DeferredPodScheduling. Setup will decode the profiles using the final gates.
func configureCompatibility(ctx context.Context, opts *options.Options, target string) (bool, error) {
	kubeconfig := opts.Deprecated.Kubeconfig
	if opts.ConfigFile != "" {
		cfg, err := options.LoadConfigFromFile(klog.FromContext(ctx), opts.ConfigFile)
		if err != nil {
			return false, err
		}
		kubeconfig = cfg.ClientConnection.Kubeconfig
	}
	cfg, err := clientcmd.BuildConfigFromFlags(opts.Master, kubeconfig)
	if err != nil {
		return false, err
	}
	client, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return discoverCompatibility(ctx, client, target, utilfeature.DefaultMutableFeatureGate)
}

func discoverCompatibility(ctx context.Context, client *discovery.DiscoveryClient, target string, gates featuregate.MutableVersionedFeatureGate) (bool, error) {
	if target == "auto" {
		info, err := client.ServerVersionWithContext(ctx)
		if err != nil {
			return false, fmt.Errorf("discover Kubernetes version: %w", err)
		}
		target = info.GitVersion
	}
	semver := target
	if strings.Count(target, ".") == 1 {
		semver += ".0"
	}
	v, err := version.ParseSemantic(semver)
	if err != nil || v.Major() != 1 || v.Minor() < 34 {
		return false, fmt.Errorf("unsupported Kubernetes version %q: expected auto or Kubernetes 1.34 or newer", target)
	}
	logger := klog.FromContext(ctx)
	if v.Minor() < 38 && gates.Enabled(features.InPlacePodVerticalScalingSchedulerPreemption) {
		gate := features.InPlacePodVerticalScalingSchedulerPreemption
		if gates.ExplicitlySet(gate) {
			return false, fmt.Errorf("%s requires a Kubernetes 1.38 or newer compatibility target, got %s", gate, target)
		}
		if err := gates.SetFromMap(map[string]bool{string(gate): false}); err != nil {
			return false, err
		}
	}
	if gates.Enabled(features.GenericWorkload) {
		if v.Minor() < 37 {
			return false, fmt.Errorf("GenericWorkload requires scheduling.k8s.io/v1beta1 PodGroups (Kubernetes 1.37 or newer), got %s", target)
		}
		groups, err := client.ServerResourcesForGroupVersionWithContext(ctx, schedulingv1beta1.SchemeGroupVersion.String())
		if err != nil {
			return false, fmt.Errorf("discover GenericWorkload APIs: %w", err)
		}
		if err := requireResources(groups, "podgroups", "podgroups/status"); err != nil {
			return false, err
		}
		if gates.Enabled(features.CompositePodGroup) {
			if err := requireResources(groups, "compositepodgroups", "compositepodgroups/status"); err != nil {
				return false, err
			}
		}
	}
	resources, err := client.ServerResourcesForGroupVersionWithContext(ctx, resourcev1.SchemeGroupVersion.String())
	if err != nil {
		return false, fmt.Errorf("discover resource.k8s.io/v1: %w", err)
	}
	if err := requireResources(resources, "resourceclaims", "resourceslices", "deviceclasses"); err != nil {
		return false, err
	}
	emptyTaints := !hasResource(resources, "devicetaintrules")
	if emptyTaints && gates.ExplicitlySet(features.DRADeviceTaintRules) && gates.Enabled(features.DRADeviceTaintRules) {
		return false, fmt.Errorf("DRADeviceTaintRules requires resource.k8s.io/v1/devicetaintrules")
	}
	logger.Info("Configured HAMi scheduler compatibility", "kubernetesVersion", target, "emptyDeviceTaintRuleInformer", emptyTaints, "resizePreemption", gates.Enabled(features.InPlacePodVerticalScalingSchedulerPreemption))
	return emptyTaints, nil
}

func hasResource(resources *metav1.APIResourceList, name string) bool {
	return slices.ContainsFunc(resources.APIResources, func(r metav1.APIResource) bool { return r.Name == name })
}

func requireResources(resources *metav1.APIResourceList, names ...string) error {
	for _, name := range names {
		if !hasResource(resources, name) {
			return fmt.Errorf("scheduler requires API %s/%s", resources.GroupVersion, name)
		}
	}
	return nil
}

// DRADeviceTaintRules is locked on in 1.38. Register only the absent type
// before the DRA tracker asks for it. Never mask a failed list or watch.
func registerEmptyDeviceTaintRules(factory informers.SharedInformerFactory) {
	factory.InformerFor(&resourcev1.DeviceTaintRule{}, func(_ kubernetes.Interface, period time.Duration) cache.SharedIndexInformer {
		return resourceinformers.NewFilteredDeviceTaintRuleInformer(fake.NewSimpleClientset(), period, nil, nil)
	})
}
