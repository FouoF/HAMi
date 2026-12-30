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
	"fmt"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/events"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/monitoring"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/reservation"
)

const Name = "HAMiDeviceScheduling"

var (
	_ fwk.PreFilterPlugin = (*Plugin)(nil)
	_ fwk.ReservePlugin   = (*Plugin)(nil)
	_ fwk.PreBindPlugin   = (*Plugin)(nil)
	_ fwk.PostBindPlugin  = (*Plugin)(nil)
	_ fwk.FilterPlugin    = (*Plugin)(nil)
	_ fwk.ScorePlugin     = (*Plugin)(nil)
	_ fwk.ScoreExtensions = (*Plugin)(nil)
)

// PlacementLimits apply to one GeneratePlacements call across all domains.
type PlacementLimits struct {
	MaxSearchTime time.Duration
	MaxPlacements int
}

func DefaultPlacementLimits() PlacementLimits {
	return PlacementLimits{MaxSearchTime: 3 * time.Second, MaxPlacements: 100}
}

func (l PlacementLimits) validate() error {
	if l.MaxSearchTime <= 0 {
		return fmt.Errorf("--placement-max-search-time must be positive, got %s", l.MaxSearchTime)
	}
	if l.MaxPlacements <= 0 {
		return fmt.Errorf("--placement-max-placements must be positive, got %d", l.MaxPlacements)
	}
	return nil
}

type Plugin struct {
	waiting          waitIndex
	placementLimits  PlacementLimits
	placementMetrics placementMetrics
	allocate         monitoring.AllocateTracker
	groupVictims     GroupVictims
	recovery         recovery
	deletedOwners    reservation.DeletedOwners
	outcomes         *metrics.SchedulerOutcomeMetrics
	recorder         events.EventRecorderLogger
	pending          prometheus.Gauge
	waitTime         prometheus.Histogram
	lastSync         atomic.Int64
	pods             corelisters.PodLister
	preemption       bool
	synced           []<-chan struct{}
	ctx              context.Context
	client           kubernetes.Interface
	allocations      *cache.AllocationCache
	nominator        fwk.PodNominator
}

func newPlugin(ctx context.Context, client kubernetes.Interface, allocations *cache.AllocationCache, nominator fwk.PodNominator, victims GroupVictims, limits PlacementLimits) *Plugin {
	return &Plugin{
		placementLimits:  limits,
		placementMetrics: newPlacementMetrics(),
		groupVictims:     victims,
		outcomes:         metrics.NewSchedulerOutcomeMetrics(),
		pending:          prometheus.NewGauge(prometheus.GaugeOpts{Name: "hami_scheduler_pending_rollbacks", Help: "Device rollbacks awaiting confirmation."}),
		waitTime:         prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hami_scheduler_node_lock_wait_seconds", Help: "Time spent acquiring device locks.", Buckets: []float64{.001, .01, .1, 1, 5, 10, 20, 30}}),
		ctx:              ctx, client: client, allocations: allocations, nominator: nominator}
}

// EnablePreemption configures device reclamation before scheduling starts.
func (p *Plugin) EnablePreemption(enabled bool) { p.preemption = enabled }

func (p *Plugin) Ready() bool {
	for _, ch := range p.synced {
		select {
		case <-ch:
		default:
			return false
		}
	}
	return p.ctx.Err() == nil
}

func (*Plugin) Name() string { return Name }
