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
	"sync"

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
	candidates *sync.Map // node name -> *candidate
	target     *assignment
	requests   device.PodDeviceRequests
	weights    util.DeviceScoringWeights
	policy     string
	attempt    string
	nominated  map[string]nominations
	removed    map[k8stypes.UID]*corev1.Pod
}

// The framework can run Filter on a clone even when the only nominee is
// the pod itself. Share results for identical membership so Score and Reserve
// see that pass. AddPod and RemovePod fork the table before changing the view.
func (r *request) Clone() fwk.StateData { return r }

type candidate struct {
	held      []*device.PodInfo
	before    *allocator.NodeUsage
	inventory *device.NodeInfo
	used      map[k8stypes.UID]*cache.Record
	devices   device.PodDevices
}

func (r *request) candidate(node string) (*candidate, error) {
	value, ok := r.candidates.Load(node)
	if !ok {
		return nil, fmt.Errorf("missing HAMi device candidate for node %q", node)
	}
	result, ok := value.(*candidate)
	if !ok {
		return nil, fmt.Errorf("invalid HAMi candidate %T for node %q", value, node)
	}
	return result, nil
}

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
