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
	"maps"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/cache"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

type cycle struct {
	fwk.CycleState
	mu        sync.Mutex
	values    map[fwk.StateKey]fwk.StateData
	group     fwk.PodGroupCycleState
	placement fwk.PlacementCycleState
}

func (c *cycle) Read(k fwk.StateKey) (fwk.StateData, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.values[k]
	if !ok {
		return nil, fwk.ErrNotFound
	}
	return v, nil
}

func (c *cycle) Write(k fwk.StateKey, v fwk.StateData) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.values == nil {
		c.values = make(map[fwk.StateKey]fwk.StateData)
	}
	c.values[k] = v
}

func (c *cycle) Delete(k fwk.StateKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.values, k)
}

func (c *cycle) Clone() fwk.CycleState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := &cycle{placement: c.placement, group: c.group}
	for k, v := range c.values {
		out.Write(k, v.Clone())
	}
	return out
}

type testNode struct {
	fwk.NodeInfo
	name   string
	labels map[string]string
	pods   []fwk.PodInfo
}

func (n testNode) Node() *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: n.name, Labels: n.labels}}
}
func (n testNode) GetPods() []fwk.PodInfo { return n.pods }

type member struct {
	fwk.PodInfo
	pod *corev1.Pod
}

func (m member) GetPod() *corev1.Pod { return m.pod }

const vendor = "testgpu"

func (c *cycle) GetPodGroupCycleState() fwk.PodGroupCycleState   { return c.group }
func (c *cycle) IsPodGroupSchedulingCycle() bool                 { return c.placement != nil }
func (c *cycle) GetPlacementCycleState() fwk.PlacementCycleState { return c.placement }

func inventory(name string) *device.NodeInfo {
	return &device.NodeInfo{ID: name, Devices: map[string][]device.DeviceInfo{vendor: {{ID: name + "-0", Type: vendor, Count: 2, Devcore: 100, Devmem: 100, Health: true}}}}
}

type backend struct {
	device.Devices
	locks  atomic.Int32
	fits   atomic.Int32
	scores atomic.Int32
}

func (*backend) GetResourceNames() device.ResourceNames {
	return device.ResourceNames{ResourceMemoryName: "test/memory"}
}
func (*backend) GenerateResourceRequests(c *corev1.Container) (device.ContainerDeviceRequest, error) {
	if c.Name != "gpu" {
		return device.ContainerDeviceRequest{}, nil
	}
	return device.ContainerDeviceRequest{Type: vendor, Nums: 1}, nil
}
func (b *backend) Fit(_ *device.SchedulingContext, ds []*device.DeviceUsage, _ device.ContainerDeviceRequest) (bool, map[string]device.ContainerDevices, string) {
	b.fits.Add(1)
	if ds[0].Used >= ds[0].Count {
		return false, nil, "full"
	}
	return true, map[string]device.ContainerDevices{vendor: {{Type: vendor, UUID: ds[0].ID}}}, ""
}
func (*backend) AddResourceUsage(_ *corev1.Pod, d *device.DeviceUsage, _ *device.ContainerDevice) error {
	d.Used++
	return nil
}
func (b *backend) ScoreNode(_ *corev1.Node, _ device.PodSingleDevice, _ []*device.DeviceUsage, _ string) float32 {
	b.scores.Add(1)
	return 0
}

func setup(t *testing.T) (*Plugin, *backend, *corev1.Pod) {
	old := device.DevicesMap
	t.Cleanup(func() { device.DevicesMap = old })
	b := &backend{}
	device.DevicesMap = map[string]device.Devices{vendor: b}
	store := cache.New(device.NewQuotaManager())
	for _, name := range []string{"a", "b"} {
		store.SetInventory(inventory(name))
	}
	noVictims := func(fwk.PodGroupCycleState, []fwk.NodeInfo) (map[k8stypes.UID]*corev1.Pod, error) { return nil, nil }
	plugin := newPlugin(t.Context(), nil, store, nil, noVictims, DefaultPlacementLimits())
	plugin.EnablePreemption(true)
	return plugin, b, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "task"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "gpu"}}}}
}

func setupNvidia(t *testing.T) (*Plugin, *corev1.Pod) {
	t.Helper()
	p, _, pod := setup(t)
	originalReq, originalSupport, originalHandshake := device.InRequestDevices, device.SupportDevices, util.HandshakeAnnos
	device.InRequestDevices, device.SupportDevices, util.HandshakeAnnos = maps.Clone(originalReq), maps.Clone(originalSupport), maps.Clone(originalHandshake)
	t.Cleanup(func() {
		device.InRequestDevices, device.SupportDevices, util.HandshakeAnnos = originalReq, originalSupport, originalHandshake
	})
	const gpu = nvidia.NvidiaGPUDevice
	device.DevicesMap = map[string]device.Devices{gpu: nvidia.InitNvidiaDevice(nvidia.NvidiaConfig{ResourceCountName: "nvidia.com/gpu", ResourceMemoryName: "nvidia.com/gpumem", ResourceCoreName: "nvidia.com/gpucores", DefaultGPUNum: 1})}
	return p, pod
}

func addResident(t *testing.T, p *Plugin, existing *corev1.Pod) {
	node := existing.Spec.NodeName
	view := p.allocations.View(node)
	record := cache.NewRecord(existing, node, string(existing.UID), device.PodDevices{vendor: {{{Type: vendor, UUID: node + "-0"}}}})
	require.NoError(t, p.allocations.Reserve(record, view.Inventory, view.Records, nil))
	t.Cleanup(func() { p.allocations.Delete(existing.UID) })
}

func testCandidate(state fwk.CycleState, node string) (*candidate, error) {
	r, err := readState[*request](state, requestKey)
	if err != nil {
		return nil, err
	}
	return r.candidate(node)
}

func TestFilterUsesTrialMembership(t *testing.T) {
	p, b, pod := setup(t)
	ctx := t.Context()
	state := &cycle{}
	_, status := p.PreFilter(ctx, state, pod, nil)
	require.Nil(t, status)
	n := testNode{name: "a"}
	for _, id := range []string{"first", "second"} {
		existing := &corev1.Pod{Spec: corev1.PodSpec{NodeName: "a"}}
		existing.UID = k8stypes.UID(id)
		addResident(t, p, existing)
		n.pods = append(n.pods, member{pod: existing})
	}
	require.Equal(t, fwk.Unschedulable, p.Filter(ctx, state, pod, n).Code())
	trial := state.Clone()
	reduced := n
	reduced.pods = n.pods[:1]
	require.Nil(t, p.RemovePod(ctx, trial, pod, n.pods[1], reduced))
	require.Nil(t, p.Filter(ctx, trial, pod, reduced))
	c, err := testCandidate(trial, "a")
	require.NoError(t, err)
	require.Equal(t, "a-0", c.devices[vendor][0][0].UUID)
	require.EqualValues(t, 1, c.before.Devices.DeviceLists[0].Device.Used)
	require.Zero(t, b.scores.Load())
	_, err = testCandidate(state, "a")
	require.Error(t, err)
	retry := trial.Clone()
	require.Nil(t, p.AddPod(ctx, retry, pod, n.pods[1], n))
	require.Equal(t, fwk.Unschedulable, p.Filter(ctx, retry, pod, n).Code())
	_, err = testCandidate(retry, "a")
	require.Error(t, err)
	_, st := p.Score(ctx, trial, pod, reduced)
	require.Nil(t, st)
	require.EqualValues(t, 3, b.fits.Load())
	require.EqualValues(t, 1, b.scores.Load())
}

func TestDeviceScoring(t *testing.T) {
	p, _, pod := setup(t)
	ctx := t.Context()
	addResident(t, p, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "member"}, Spec: corev1.PodSpec{NodeName: "b"}})
	for _, strategy := range []string{"binpack", "spread"} {
		state := &cycle{}
		pod.Annotations = map[string]string{util.NodeSchedulerPolicyAnnotationKey: strategy}
		_, st := p.PreFilter(ctx, state, pod, nil)
		require.Nil(t, st)
		existing := member{pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{UID: "member"},
			Spec:       corev1.PodSpec{NodeName: "b"},
		}}
		// The same UID in two views must only occupy one of the two slots.
		nodes := []testNode{{name: "a"}, {name: "b", pods: []fwk.PodInfo{existing, existing}}}
		var wg sync.WaitGroup
		for _, n := range nodes {
			wg.Go(func() {
				if st := p.Filter(ctx, state, pod, n); st != nil {
					t.Errorf("filter: %v", st)
				}
			})
		}
		wg.Wait()
		scores := make(fwk.NodeScoreList, len(nodes))
		for i, n := range nodes {
			raw, st := p.Score(ctx, state, pod, n)
			require.Nil(t, st)
			scores[i] = fwk.NodeScore{Name: n.name, Score: raw}
		}
		require.Nil(t, p.NormalizeScore(ctx, state, pod, scores))
		want := int64(0)
		if strategy == "spread" {
			want = fwk.MaxScore
		}
		require.Equal(t, want, scores[0].Score)
		require.Equal(t, fwk.MaxScore-want, scores[1].Score)
	}
}

func TestNoDeviceRequest(t *testing.T) {
	p, b, pod := setup(t)
	pod.Spec.Containers[0].Name = "cpu"
	state := &cycle{}
	_, st := p.PreFilter(t.Context(), state, pod, nil)
	require.Equal(t, fwk.Skip, st.Code())
	score, st := p.Score(t.Context(), state, pod, testNode{name: "a"})
	require.Nil(t, st)
	require.Zero(t, score)
	require.Zero(t, b.fits.Load())
}

func TestNormalizeScore(t *testing.T) {
	p := &Plugin{}
	scores := fwk.NodeScoreList{{Score: -2}, {Score: 0}, {Score: 2}}
	require.Nil(t, p.NormalizeScore(t.Context(), nil, nil, scores))
	require.Equal(t, fwk.NodeScoreList{{Score: 0}, {Score: 50}, {Score: 100}}, scores)
	ties := fwk.NodeScoreList{{Score: 7}, {Score: 7}}
	require.Nil(t, p.NormalizeScore(t.Context(), nil, nil, ties))
	require.Equal(t, ties[0].Score, ties[1].Score)
}

func TestInvalidRequest(t *testing.T) {
	p, b, pod := setup(t)
	pod.Annotations = map[string]string{util.DeviceScoringWeightsAnnotationKey: "broken"}
	_, st := p.PreFilter(t.Context(), &cycle{}, pod, nil)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, st.Code())
	require.Zero(t, b.fits.Load())
}

type placement struct{ *cycle }

func (*placement) GetPodGroupCycleState() fwk.PodGroupCycleState { return nil }
func (*placement) ShouldRecordPluginMetrics() bool               { return false }

func TestGroupReserveAndCommit(t *testing.T) {
	p, _, a := setup(t)
	ctx := t.Context()
	shared := &placement{&cycle{}}
	first := &cycle{placement: shared}
	second := &cycle{placement: shared}
	n := testNode{name: "a"}
	_, st := p.PreFilter(ctx, first, a, nil)
	require.Nil(t, st)
	require.Nil(t, p.Filter(ctx, first, a, n))
	require.Nil(t, p.Reserve(ctx, first, a, "a"))
	require.Nil(t, p.allocations.Lookup(a.UID))
	require.Empty(t, a.Annotations)
	b := a.DeepCopy()
	b.UID = "second"
	n.pods = []fwk.PodInfo{member{pod: a}}
	_, st = p.PreFilter(ctx, second, b, nil)
	require.Nil(t, st)
	require.Nil(t, p.Filter(ctx, second, b, n))
	plan, err := testCandidate(second, "a")
	require.NoError(t, err)
	require.EqualValues(t, 1, plan.before.Devices.DeviceLists[0].Device.Used)
	require.Nil(t, p.Reserve(ctx, second, b, "a"))
	p.Unreserve(ctx, second, b, "a")
	p.Unreserve(ctx, first, a, "a")
	_, err = shared.Read(trialKey)
	require.ErrorIs(t, err, fwk.ErrNotFound)
	first.placement = nil
	second.placement = nil
	require.Nil(t, p.Reserve(ctx, first, a, "a"))
	require.Nil(t, p.Reserve(ctx, second, b, "a"))
	require.Len(t, p.allocations.View("a").Records, 2)
	p.PostBind(ctx, first, a, "a")
	p.Unreserve(ctx, second, b, "a")
	require.True(t, p.allocations.Lookup(a.UID).Bound)
	require.Nil(t, p.allocations.Lookup(b.UID))
	p.allocations.Delete(a.UID)
}

type nominator struct {
	fwk.PodNominator
	pods []fwk.PodInfo
}

func (n nominator) NominatedPodsForNode(_ klog.Logger, _ string) []fwk.PodInfo { return n.pods }

func TestNominationsProtectedOnBothPasses(t *testing.T) {
	p, _, pod := setup(t)
	nominee := pod.DeepCopy()
	nominee.UID = "nominee"
	p.nominator = nominator{pods: []fwk.PodInfo{member{pod: nominee}}}
	n := testNode{name: "a"}
	ctx := t.Context()
	state := &cycle{}
	_, st := p.PreFilter(ctx, state, pod, []fwk.NodeInfo{n})
	require.Nil(t, st)
	for _, first := range []bool{true, false} {
		trial := state.Clone()
		node := n
		if first {
			node.pods = []fwk.PodInfo{member{pod: nominee}}
		}
		require.Nil(t, p.Filter(ctx, trial, pod, node))
		result, err := testCandidate(trial, n.name)
		require.NoError(t, err)
		require.EqualValues(t, 1, result.before.Devices.DeviceLists[0].Device.Used)
		require.Nil(t, p.allocations.Lookup(nominee.UID))
	}
	victim := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "victim"}, Spec: corev1.PodSpec{NodeName: "a"}}
	addResident(t, p, victim)
	n.pods = []fwk.PodInfo{member{pod: victim}}
	require.Equal(t, fwk.Unschedulable, p.Filter(ctx, state, pod, n).Code())
	trial := state.Clone()
	require.Nil(t, p.RemovePod(ctx, trial, pod, n.pods[0], n))
	require.Nil(t, p.Filter(ctx, trial, pod, testNode{name: "a"}))
	require.Nil(t, p.AddPod(ctx, trial, pod, n.pods[0], n))
	require.Equal(t, fwk.Unschedulable, p.Filter(ctx, trial, pod, n).Code())
	require.NotNil(t, p.allocations.Lookup(victim.UID))
}

func TestPreemptionDisabledRetainsVictimDevices(t *testing.T) {
	p, _, pod := setup(t)
	p.EnablePreemption(false)
	ctx := t.Context()
	state := &cycle{}
	_, st := p.PreFilter(ctx, state, pod, nil)
	require.Nil(t, st)
	n := testNode{name: "a"}
	for _, uid := range []k8stypes.UID{"first", "second"} {
		victim := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: uid}, Spec: corev1.PodSpec{NodeName: "a"}}
		addResident(t, p, victim)
		require.Nil(t, p.RemovePod(ctx, state, pod, member{pod: victim}, n))
	}
	require.Equal(t, fwk.UnschedulableAndUnresolvable, p.Filter(ctx, state, pod, n).Code())
}

func TestGroupPreemptionInitialVictims(t *testing.T) {
	p, _, pod := setup(t)
	ctx := t.Context()
	n := testNode{name: "a"}
	victims := map[k8stypes.UID]*corev1.Pod{}
	for _, id := range []k8stypes.UID{"one", "two"} {
		v := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: id}, Spec: corev1.PodSpec{NodeName: "a"}}
		addResident(t, p, v)
		victims[id] = v
	}
	p.groupVictims = func(fwk.PodGroupCycleState, []fwk.NodeInfo) (map[k8stypes.UID]*corev1.Pod, error) {
		return victims, nil
	}
	shared := &placement{&cycle{}}
	// No RemovePod callbacks precede this first pass.
	p.EnablePreemption(false)
	state := &cycle{placement: shared}
	_, st := p.PreFilter(ctx, state, pod, []fwk.NodeInfo{n})
	require.Nil(t, st)
	require.Equal(t, fwk.UnschedulableAndUnresolvable, p.Filter(ctx, state, pod, n).Code())
	pod.Annotations = map[string]string{util.TopologyGangSizeAnnotationKey: "1"}
	g := group{pods: []*corev1.Pod{pod}}
	parent := &fwk.Placement{Nodes: []fwk.NodeInfo{n}}
	gs := groupState{scopes: map[*fwk.Placement]*placement{}}
	plans, st := p.GeneratePlacements(ctx, gs, g, parent)
	require.Nil(t, st)
	require.Len(t, plans.Placements, 1)
	state = &cycle{placement: gs.PlacementState(plans.Placements[0])}
	_, st = p.PreFilter(ctx, state, pod, []fwk.NodeInfo{n})
	require.Nil(t, st)
	require.Equal(t, fwk.Unschedulable, p.Filter(ctx, state, pod, n).Code())
	p.EnablePreemption(true)
	plans, st = p.GeneratePlacements(ctx, gs, g, parent)
	require.Nil(t, st)
	require.Len(t, plans.Placements, 1)
	state = &cycle{placement: gs.PlacementState(plans.Placements[0])}
	_, st = p.PreFilter(ctx, state, pod, []fwk.NodeInfo{n})
	require.Nil(t, st)
	require.Nil(t, p.Filter(ctx, state, pod, n))
	restored := member{pod: victims["one"]}
	require.Nil(t, p.AddPod(ctx, state, pod, restored, n))
	r, err := readState[*request](state, requestKey)
	require.NoError(t, err)
	require.Len(t, r.removed, 1)
	require.Equal(t, []string{"two"}, p.remoteUsage(r, nil).Removed)
	require.Len(t, victims, 2)
	require.Nil(t, p.RemovePod(ctx, state, pod, restored, n))
	r, err = readState[*request](state, requestKey)
	require.NoError(t, err)
	require.Len(t, r.removed, 2)
	require.Len(t, p.allocations.View("a").Records, 2)
}

func TestSelfNominationFilterClone(t *testing.T) {
	p, _, pod := setup(t)
	p.nominator = nominator{pods: []fwk.PodInfo{member{pod: pod}}}
	n := testNode{name: "a"}
	ctx := t.Context()
	state := &cycle{}
	_, st := p.PreFilter(ctx, state, pod, []fwk.NodeInfo{n})
	require.Nil(t, st)
	// When the only nominee is the scheduling Pod the framework runs
	// Filter on a clone without AddPod and skips the second pass.
	require.Nil(t, p.Filter(ctx, state.Clone(), pod, n))
	_, st = p.Score(ctx, state, pod, n)
	require.Nil(t, st)
	require.Nil(t, p.Reserve(ctx, state, pod, n.name))
	p.Unreserve(ctx, state, pod, n.name)
}

// The scheduler has processed the victim deletion, but HAMi's informer has
// not. The winner must commit in this cycle or it loses its nomination.
func TestReserveAfterVictimLeftNodeInfo(t *testing.T) {
	p, _, winner := setup(t)
	ctx := t.Context()
	victim := winner.DeepCopy()
	victim.UID, victim.Spec.NodeName = "victim", "a"
	addResident(t, p, victim)
	require.NoError(t, p.allocations.Confirm(victim.UID, "a", string(victim.UID)))
	n := testNode{name: "a"}
	state := &cycle{}
	_, st := p.PreFilter(ctx, state, winner, []fwk.NodeInfo{n})
	require.Nil(t, st)
	require.Nil(t, p.Filter(ctx, state, winner, n))
	plan, err := testCandidate(state, n.name)
	require.NoError(t, err)
	require.Empty(t, plan.used)
	require.Nil(t, p.Reserve(ctx, state, winner, n.name))
	require.NotNil(t, p.allocations.Lookup(victim.UID))
	p.removePod(victim)
	require.NotNil(t, p.allocations.Lookup(winner.UID))
	p.Unreserve(ctx, state, winner, n.name)
}
