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
	"math"

	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
)

func (*Plugin) Score(_ context.Context, state fwk.CycleState, _ *corev1.Pod, node fwk.NodeInfo) (int64, *fwk.Status) {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return 0, fwk.AsStatus(err)
	}
	if r.attempt == "" {
		return 0, nil
	}
	name := node.Node().Name
	c, err := readState[*candidate](state, candidateKey(name))
	if err != nil {
		return 0, fwk.AsStatus(err)
	}
	score := allocator.Score(name, c.before, c.devices, r.policy)
	// Keep fractional usage differences until the framework normalizes all nodes.
	raw := math.Round(float64(score.Score) * 1e6)
	// Leave space for the difference between positive and negative scores.
	if math.IsNaN(raw) || math.Abs(raw) >= math.MaxInt64/2 {
		return 0, fwk.NewStatus(fwk.Error, "invalid device score for "+name)
	}
	if policy.NodePolicyUsesSpread(r.policy) {
		raw = -raw
	}
	return int64(raw), nil
}

func (p *Plugin) ScoreExtensions() fwk.ScoreExtensions { return p }

func (*Plugin) NormalizeScore(_ context.Context, _ fwk.CycleState, _ *corev1.Pod, scores fwk.NodeScoreList) *fwk.Status {
	if len(scores) == 0 {
		return nil
	}
	lo, hi := scores[0].Score, scores[0].Score
	for _, s := range scores[1:] {
		lo = min(lo, s.Score)
		hi = max(hi, s.Score)
	}
	for i, s := range scores {
		scores[i].Score = 0
		if hi != lo {
			scores[i].Score = int64(math.Round(float64(s.Score-lo) * float64(fwk.MaxScore) / float64(hi-lo)))
		}
	}
	return nil
}
