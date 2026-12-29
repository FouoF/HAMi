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
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/monitoring"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
	"github.com/Project-HAMi/HAMi/pkg/tracing"
)

func (p *Plugin) IsSynced() bool                                         { return p.Ready() }
func (p *Plugin) IsLeader() bool                                         { return p.Ready() }
func (p *Plugin) LastSyncSuccessTime() int64                             { return p.lastSync.Load() }
func (p *Plugin) GetQuotaManager() *device.QuotaManager                  { return p.allocations.Quota() }
func (p *Plugin) GetAllocationMetrics() *metrics.SchedulerOutcomeMetrics { return p.outcomes }
func (p *Plugin) InspectPods() []*device.PodInfo                         { _, pods := p.allocations.Snapshot(); return pods }

func (p *Plugin) InspectAllNodesUsage() *map[string]*allocator.NodeUsage {
	nodes, pods := p.allocations.Snapshot()
	usage := make(map[string]*allocator.NodeUsage, len(nodes))
	for name, node := range nodes {
		usage[name] = allocator.BuildNodeUsage(node, &corev1.Pod{})
	}
	for _, pod := range pods {
		if n := usage[pod.NodeID]; n != nil {
			n.AddPod(pod)
		}
	}
	return &usage
}

func (p *Plugin) InspectReservedMemory() map[string]map[string]int64 {
	pods := p.InspectPods()
	var claims []reservation.Claim
	for _, r := range p.allocations.Reservations() {
		if r.Status.Phase == reservation.Held && !r.Expired() && !r.Consumed(pods) {
			claims = append(claims, r.Claim())
		}
	}
	out := map[string]map[string]int64{}
	for _, entry := range reservation.Entries(claims, pods) {
		if out[entry.NodeID] == nil {
			out[entry.NodeID] = map[string]int64{}
		}
		for _, d := range slices.Concat(entry.Devices[nvidia.NvidiaGPUDevice]...) {
			out[entry.NodeID][d.UUID] += d.Usedmem
		}
	}
	return out
}

type placementMetrics struct {
	duration   prometheus.Histogram
	candidates prometheus.Histogram
	exhausted  *prometheus.CounterVec
}

func newPlacementMetrics() placementMetrics {
	m := placementMetrics{
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "hami_scheduler_placement_search_duration_seconds",
			Help:    "Time spent generating HAMi PodGroup placements, excluding native placement evaluation.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 10, 30},
		}),
		candidates: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "hami_scheduler_placement_candidates",
			Help:    "Number of candidate placements returned per HAMi PodGroup search.",
			Buckets: []float64{0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000},
		}),
		exhausted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hami_scheduler_placement_budget_exhausted_total",
			Help: "HAMi PodGroup searches that reached a placement generation limit.",
		}, []string{"reason"}),
	}
	for _, reason := range []string{limitTime, limitPlacements} {
		m.exhausted.WithLabelValues(reason)
	}
	return m
}

func (p *Plugin) Registry(legacy bool) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.NewBuildInfoCollector(), p.pending, p.waitTime, p.placementMetrics.duration, p.placementMetrics.candidates, p.placementMetrics.exhausted)
	monitoring.NewClusterManager("vGPU", reg, p, legacy)
	return reg
}

func (p *Plugin) allocationType(pod *corev1.Pod) string {
	if record := p.allocations.Lookup(pod.UID); record != nil {
		return monitoring.AllocationType(record.Info.Devices)
	}
	return "unknown"
}

func (d *delivery) vendor() string {
	if len(d.vendors) == 1 {
		return d.vendors[0]
	}
	if len(d.vendors) > 1 {
		return "mixed"
	}
	return "unknown"
}

func startSpan(ctx context.Context, pod *corev1.Pod, stage string, trial bool) (context.Context, trace.Span) {
	return tracing.Tracer().Start(tracing.Extract(ctx, pod.Annotations), "hami."+stage, trace.WithAttributes(attribute.String("k8s.pod.uid", string(pod.UID)), attribute.Bool("hami.simulation", trial)))
}

func (p *Plugin) acquire(ctx context.Context, d *delivery) error {
	start := time.Now()
	err := d.lock(ctx)
	p.waitTime.Observe(time.Since(start).Seconds())
	return err
}
