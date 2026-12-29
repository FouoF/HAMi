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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

const requestKey fwk.StateKey = Name + "/request"

type request struct {
	target    *assignment
	requests  device.PodDeviceRequests
	weights   util.DeviceScoringWeights
	policy    string
	attempt   string
	nominated map[string]nominations
	removed   map[k8stypes.UID]*corev1.Pod
}

// Values are immutable after publication. Each Filter replaces only its
// node's entry, so a cloned cycle can retry a node without affecting its parent.
func (r *request) Clone() fwk.StateData { return r }

type candidate struct {
	held      []*device.PodInfo
	before    *allocator.NodeUsage
	inventory *device.NodeInfo
	used      map[k8stypes.UID]*cache.Record
	devices   device.PodDevices
}

func (c *candidate) Clone() fwk.StateData { return c }

func candidateKey(node string) fwk.StateKey { return fwk.StateKey(Name + "/node/" + node) }

func readState[T fwk.StateData](state fwk.CycleState, key fwk.StateKey) (T, error) {
	var zero T
	data, err := state.Read(key)
	if err != nil {
		return zero, fmt.Errorf("read %s: %w", key, err)
	}
	value, ok := data.(T)
	if !ok {
		return zero, fmt.Errorf("unexpected state %T for %s", data, key)
	}
	return value, nil
}
