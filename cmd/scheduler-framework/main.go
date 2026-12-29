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
	"flag"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/cli"
	_ "k8s.io/component-base/logs/json/register"
	_ "k8s.io/component-base/metrics/prometheus/clientgo"
	_ "k8s.io/component-base/metrics/prometheus/version"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/ascend"
	"github.com/Project-HAMi/HAMi/pkg/device/hygon"
	"github.com/Project-HAMi/HAMi/pkg/device/iluvatar"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/admission"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/plugins/devicescheduling"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/topology"
	"github.com/Project-HAMi/HAMi/pkg/tracing"
	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
)

func main() {
	var path string
	var http endpoints
	var preemption bool
	placement := devicescheduling.DefaultPlacementLimits()
	var active *devicescheduling.Plugin
	factory := func(ctx context.Context, _ runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
		if active != nil {
			return nil, fmt.Errorf("HAMi device scheduling requires a single owning profile")
		}
		if config.SchedulerName != h.ProfileName() {
			return nil, fmt.Errorf("HAMi scheduler name %q differs from profile %q", config.SchedulerName, h.ProfileName())
		}
		if config.NodeLockRetryTimeout < 0 || config.TopologyScoreWeight < 0 || math.IsNaN(float64(config.TopologyScoreWeight)) || math.IsInf(float64(config.TopologyScoreWeight), 0) {
			return nil, fmt.Errorf("invalid lock retry duration or topology score weight")
		}
		if !util.IsValidNodeSchedulerPolicy(config.NodeSchedulerPolicy) || !util.IsValidGPUSchedulerPolicy(device.GPUSchedulerPolicy) {
			return nil, fmt.Errorf("invalid HAMi scheduler policies %q and %q", config.NodeSchedulerPolicy, device.GPUSchedulerPolicy)
		}
		cfg, err := config.LoadConfig(path)
		if err != nil {
			return nil, err
		}
		client.KubeClient = h.ClientSet()
		if err := config.InitDevicesWithConfig(cfg); err != nil {
			return nil, err
		}
		http.placement = utilfeature.DefaultFeatureGate.Enabled(features.GenericWorkload) && utilfeature.DefaultFeatureGate.Enabled(features.TopologyAwareWorkloadScheduling)
		if _, err := topology.ParseTiers(config.TopologyTierLabels); err != nil {
			return nil, err
		}
		if !http.placement && (config.TopologyTierLabels != "" || util.PolicyContains(config.NodeSchedulerPolicy, util.NodeSchedulerPolicySuperpod)) {
			return nil, fmt.Errorf("enable GenericWorkload and TopologyAwareWorkloadScheduling for HAMi topology")
		}
		if config.TopologyMode != util.TopologyModeHard && config.TopologyMode != util.TopologyModeSoft {
			return nil, fmt.Errorf("invalid topology mode %q", config.TopologyMode)
		}

		plugin, err := devicescheduling.NewWithHandle(ctx, h, groupVictims, placement)
		if err != nil {
			return nil, err
		}
		active = plugin
		plugin.EnablePreemption(preemption)
		if err := http.start(ctx, plugin); err != nil {
			return nil, err
		}
		// The chart delays informer startup until the scheduler wins its lease.
		pods := h.SharedInformerFactory().Core().V1().Pods().Lister()
		go wait.UntilWithContext(ctx, func(context.Context) {
			if plugin.Ready() {
				admission.UpdateLeaderLabel(pods)
			}
		}, 2*time.Second)
		return plugin, nil
	}
	command := schedulerCommand(app.WithPlugin(devicescheduling.Name, factory), func(sched *scheduler.Scheduler) error {
		if active == nil {
			return fmt.Errorf("scheduler profile must enable %s", devicescheduling.Name)
		}
		return observeProfile(sched, config.SchedulerName, active.GetAllocationMetrics(), preemption)
	})
	flags := pflag.NewFlagSet("HAMi", pflag.ContinueOnError)
	vendorFlags := flag.NewFlagSet("vendors", flag.ContinueOnError)
	ascend.ParseConfig(vendorFlags)
	iluvatar.ParseConfig(vendorFlags)
	hygon.ParseConfig(vendorFlags)
	flags.AddGoFlagSet(vendorFlags)
	flags.StringVar(&config.TopologyMode, "topology-mode", util.TopologyModeSoft, "Topology policy for native PodGroups")
	flags.StringVar(&config.TopologyTierLabels, "topology-tier-labels", "", "Comma-separated topology labels in order of increasing distance")
	flags.Float32Var(&config.TopologyScoreWeight, "topology-score-weight", config.DefaultTopologyScoreWeight, "Weight for placement locality")
	flags.DurationVar(&placement.MaxSearchTime, "placement-max-search-time", placement.MaxSearchTime, "Time budget for one HAMi PodGroup placement search")
	flags.IntVar(&placement.MaxPlacements, "placement-max-placements", placement.MaxPlacements, "Maximum candidate placements per HAMi PodGroup search")
	flags.BoolVar(&http.legacy, "legacy-metrics", false, "Include legacy HAMi metrics")
	flags.StringVar(&http.metrics, "hami-metrics-address", "", "HAMi Prometheus listen address")
	flags.StringVar(&http.address, "hami-http-address", "", "HAMi webhook and health endpoint address")
	flags.StringVar(&http.cert, "hami-cert-file", "", "Webhook certificate")
	flags.StringVar(&http.key, "hami-key-file", "", "Webhook private key")
	flags.StringVar(&config.SchedulerName, "hami-scheduler-name", "hami-scheduler", "Profile selected by the admission webhook")
	flags.BoolVar(&config.ForceOverwriteDefaultScheduler, "force-overwrite-default-scheduler", true, "Assign the HAMi scheduler to device pods")
	flags.StringVar(&config.DevicePluginNamespace, "device-plugin-namespace", "", "Namespace of the device plugin service account")
	flags.StringVar(&config.DevicePluginServiceAccount, "device-plugin-service-account", "", "Device plugin service account allowed to request NUMA refits")
	flags.BoolVar(&config.GPUReservations, "gpu-reservations", false, "Honor GPUReservation objects")
	flags.BoolVar(&preemption, "device-preemption", false, "Allow preemption to reclaim HAMi devices")
	flags.StringToStringVar(&config.NodeLabelSelector, "node-label-selector", nil, "Device node selector")
	flags.StringVar(&path, "device-config-file", "", "HAMi device configuration file")
	flags.StringVar(&config.NodeSchedulerPolicy, "node-scheduler-policy", util.NodeSchedulerPolicyBinpack.String(), "HAMi node scoring policy")
	flags.StringVar(&device.GPUSchedulerPolicy, "gpu-scheduler-policy", util.GPUSchedulerPolicySpread.String(), "HAMi device selection policy")
	flags.DurationVar(&config.NodeLockRetryTimeout, "node-lock-retry-timeout", 28*time.Second, "Maximum wait for a device delivery lock")
	command.Flags().AddFlagSet(flags)
	// kube-scheduler renders only its own named flag sets in --help.
	command.Long += "\n\nHAMi flags:\n" + flags.FlagUsages()
	shutdown, err := tracing.Setup(context.Background(), "hami-scheduler")
	if err != nil {
		klog.Fatal(err)
	}
	code := cli.Run(command)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := shutdown(ctx); err != nil {
		klog.ErrorS(err, "Flush scheduler traces")
	}
	cancel()
	os.Exit(code)
}
