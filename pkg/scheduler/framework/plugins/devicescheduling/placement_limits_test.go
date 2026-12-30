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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func TestPlacementLimits(t *testing.T) {
	require.Equal(t, PlacementLimits{MaxSearchTime: 3 * time.Second, MaxPlacements: 100}, DefaultPlacementLimits())
	for _, invalid := range []PlacementLimits{
		{MaxSearchTime: time.Second}, {MaxSearchTime: time.Second, MaxPlacements: -1},
		{MaxPlacements: 1}, {MaxSearchTime: -time.Second, MaxPlacements: 1},
	} {
		require.Error(t, invalid.validate())
	}
}

// Slow one domain without depending on the machine's speed.
type slowFit struct {
	*backend
	slowCard string
}

func (b *slowFit) Fit(s *device.SchedulingContext, ds []*device.DeviceUsage, r device.ContainerDeviceRequest) (bool, map[string]device.ContainerDevices, string) {
	if ds[0].ID == b.slowCard {
		time.Sleep(time.Second)
	}
	return b.backend.Fit(s, ds, r)
}

func TestPlacementSearchBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		maxPlans  int
		slowCard  string
		wantPlans int
		reason    string
	}{
		{"within budget", 3, "", 2, ""},
		{"count across domains", 1, "b-0", 1, "placements"},
		{"time across domains", 3, "b-0", 1, "time"},
		{"time before first candidate", 3, "a-0", 0, "time"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, b, pod := setup(t)
				p.placementLimits = PlacementLimits{MaxSearchTime: 500 * time.Millisecond, MaxPlacements: tc.maxPlans}
				device.DevicesMap[vendor] = &slowFit{b, tc.slowCard}
				pod.Annotations = map[string]string{util.NodeSchedulerPolicyAnnotationKey: string(util.NodeSchedulerPolicySuperpod)}
				parent := &fwk.Placement{}
				for _, name := range []string{"a", "b"} {
					parent.Nodes = append(parent.Nodes, testNode{name: name, labels: map[string]string{util.SuperPodIDLabel: name}})
				}
				state := groupState{scopes: map[*fwk.Placement]*placement{}}
				g := group{pods: []*corev1.Pod{pod}}
				result, st := p.GeneratePlacements(t.Context(), state, g, parent)
				require.Nil(t, st)
				require.Len(t, result.Placements, max(1, tc.wantPlans))
				require.Len(t, state.scopes, max(1, tc.wantPlans))
				for _, pl := range result.Placements {
					target, err := placementTarget(&cycle{placement: state.PlacementState(pl)}, pod.UID)
					require.NoError(t, err)
					require.NotNil(t, target)
					if tc.wantPlans == 0 {
						require.Equal(t, "HAMi placement search timed out", target.reject)
						require.Empty(t, target.node)
					} else {
						require.Equal(t, pl.Nodes[0].Node().Name, target.node)
					}
				}
				families, err := p.Registry(false).Gather()
				require.NoError(t, err)
				seen := map[string]bool{}
				for _, family := range families {
					switch family.GetName() {
					case "hami_scheduler_placement_search_duration_seconds", "hami_scheduler_placement_candidates":
						h := family.Metric[0].GetHistogram()
						require.Equal(t, uint64(1), h.GetSampleCount())
						if family.GetName() == "hami_scheduler_placement_candidates" {
							require.InDelta(t, tc.wantPlans, h.GetSampleSum(), 0)
						} else if tc.reason == "time" {
							require.InDelta(t, 1, h.GetSampleSum(), 0)
						} else {
							require.Zero(t, h.GetSampleSum())
						}
						seen[family.GetName()] = true
					case "hami_scheduler_placement_budget_exhausted_total":
						for _, m := range family.Metric {
							require.Len(t, m.Label, 1)
							require.Equal(t, "reason", m.Label[0].GetName())
							reason := m.Label[0].GetValue()
							seen[reason] = true
							if tc.reason == reason {
								require.InDelta(t, 1, m.GetCounter().GetValue(), 0)
							} else {
								require.Zero(t, m.GetCounter().GetValue())
							}
						}
					}
				}
				require.Equal(t, map[string]bool{"hami_scheduler_placement_search_duration_seconds": true, "hami_scheduler_placement_candidates": true, "time": true, "placements": true}, seen)
			})
		})
	}
}

func TestPlacementSearchCancellation(t *testing.T) {
	p, _, pod := setup(t)
	pod.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "1"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, st := p.GeneratePlacements(ctx, groupState{}, group{pods: []*corev1.Pod{pod}}, &fwk.Placement{})
	require.Equal(t, fwk.Error, st.Code())
	require.ErrorIs(t, st.AsError(), context.Canceled)
}

func TestPlacementBudgetIncludesInformerWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, _, pod := setup(t)
		p.synced = []<-chan struct{}{make(chan struct{})}
		pod.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "1"}
		start := time.Now()
		state := groupState{scopes: map[*fwk.Placement]*placement{}}
		nodes := []fwk.NodeInfo{testNode{name: "a"}}
		result, st := p.GeneratePlacements(t.Context(), state, group{pods: []*corev1.Pod{pod}}, &fwk.Placement{Nodes: nodes})
		require.Nil(t, st)
		require.Len(t, result.Placements, 1)
		cycle := &cycle{placement: state.PlacementState(result.Placements[0])}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, st = p.PreFilter(ctx, cycle, pod, nodes)
		require.Nil(t, st)
		st = p.Filter(ctx, cycle, pod, nodes[0])
		require.Equal(t, fwk.Unschedulable, st.Code())
		require.Equal(t, "HAMi placement search timed out", st.Message())
		require.Equal(t, p.placementLimits.MaxSearchTime, time.Since(start))
	})
}
