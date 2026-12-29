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

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	klog "k8s.io/klog/v2"

	versionmetrics "github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/monitoring"
)

// startMetricsServer binds the metrics address before serving so startup
// failures are synchronous. Runtime serving errors are reported to errCh.
func startMetricsServer(ctx context.Context, wg *sync.WaitGroup, bindAddress string, metricsProvider monitoring.Provider, legacyMetrics bool, errCh chan<- error) (net.Listener, error) {
	listener, err := listenTCP("tcp", bindAddress)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on the metrics address %s: %w", bindAddress, err)
	}
	klog.InfoS("Metrics listener initialized", "address", listener.Addr())
	wg.Go(func() {
		if err := initMetrics(ctx, listener, metricsProvider, legacyMetrics); err != nil {
			errCh <- fmt.Errorf("metrics server error: %w", err)
		}
	})
	return listener, nil
}

// initMetrics registers the scheduler collectors and serves them on listener
// until ctx is canceled or the HTTP server returns an error. The caller owns
// the listener.
func initMetrics(ctx context.Context, listener net.Listener, metricsProvider monitoring.Provider, legacyMetrics bool) error {
	klog.Info("Initializing metrics for scheduler")
	reg := prometheus.NewRegistry()
	reg.MustRegister(versionmetrics.NewBuildInfoCollector())

	monitoring.NewClusterManager("vGPU", reg, metricsProvider, legacyMetrics)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return serve(ctx, listener, mux, nil)
}
