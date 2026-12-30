/*
Copyright 2014 The Kubernetes Authors.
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

	"github.com/spf13/cobra"
	"k8s.io/apiserver/pkg/server/signals"
	"k8s.io/client-go/tools/cache"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/cli/globalflag"
	"k8s.io/component-base/compatibility"
	"k8s.io/component-base/featuregate"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	featuremetrics "k8s.io/component-base/metrics/prometheus/feature"
	"k8s.io/component-base/term"
	"k8s.io/component-base/version/verflag"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	"k8s.io/kubernetes/cmd/kube-scheduler/app/options"
	"k8s.io/kubernetes/pkg/scheduler"
)

// Keep the v1.38 command lifecycle and instrument the completed profile before Run.
func schedulerCommand(factory app.Option, instrument func(*scheduler.Scheduler) error) *cobra.Command {
	opts := options.NewOptions()
	var targetVersion string
	cmd := &cobra.Command{
		Use:               "scheduler-framework",
		Long:              "Kubernetes scheduler with HAMi device scheduling.",
		Args:              cobra.NoArgs,
		PersistentPreRunE: func(*cobra.Command, []string) error { return opts.ComponentGlobalsRegistry.Set() },
		RunE: func(cmd *cobra.Command, _ []string) error {
			verflag.PrintAndExitIfRequested()
			fg := opts.ComponentGlobalsRegistry.FeatureGateFor(compatibility.DefaultKubeComponent)
			if err := logsapi.ValidateAndApply(opts.Logs, fg); err != nil {
				return err
			}
			cliflag.PrintFlags(cmd.Flags())
			name, err := cache.NewInformerName("kube-scheduler")
			if err != nil {
				return err
			}
			opts.InformerName = name
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			stop := signals.SetupSignalHandler()
			go func() {
				select {
				case <-stop:
					cancel()
				case <-ctx.Done():
				}
			}()
			cc, sched, err := setupScheduler(ctx, opts, factory, targetVersion)
			if err != nil {
				return err
			}
			if err := instrument(sched); err != nil {
				return err
			}
			mutable, ok := fg.(featuregate.MutableFeatureGate)
			if !ok {
				return fmt.Errorf("unexpected scheduler feature gate %T", fg)
			}
			mutable.AddMetrics(featuremetrics.RecordFeatureInfo)
			opts.ComponentGlobalsRegistry.AddMetrics()
			return app.Run(ctx, cc, sched)
		},
	}
	nfs := opts.Flags
	nfs.FlagSet("HAMi").StringVar(&targetVersion, "hami-kubernetes-version", "auto", "Kubernetes compatibility target (auto or a version such as 1.34). API availability is always discovered.")
	verflag.AddFlags(nfs.FlagSet("global"))
	globalflag.AddGlobalFlags(nfs.FlagSet("global"), "kube-scheduler", logs.SkipLoggingConfigurationFlags())
	for _, flags := range nfs.FlagSets {
		cmd.Flags().AddFlagSet(flags)
	}
	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, *nfs, cols)
	return cmd
}
