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

package monitoring

import (
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/amd"
	"github.com/Project-HAMi/HAMi/pkg/device/common"
	"github.com/Project-HAMi/HAMi/pkg/device/googletpu"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/device/remotegpu"
	"github.com/Project-HAMi/HAMi/pkg/device/tecorigin"
	versionmetrics "github.com/Project-HAMi/HAMi/pkg/metrics"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/allocator"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/policy"
)

func TestTPUChipMetrics(t *testing.T) {
	chip := func(id string, healthy bool, used int64) *policy.DeviceListsScore {
		return &policy.DeviceListsScore{Device: &device.DeviceUsage{
			ID: id, DeviceVendor: googletpu.GoogleTPUDevice, Health: healthy, Used: used,
		}}
	}
	provider := &fakeMetricsProvider{nodeUsage: map[string]*allocator.NodeUsage{
		"tpu-node": {
			Node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{googletpu.AcceleratorLabel: "tpu-v5-lite-podslice", googletpu.TopologyLabel: "2x2"},
				Annotations: map[string]string{common.DeviceCordonAnnotation: "chip-2"},
			}},
			Devices: policy.DeviceUsageList{DeviceLists: []*policy.DeviceListsScore{
				chip("chip-0", true, 2), chip("chip-1", true, 0), chip("chip-2", true, 0), chip("chip-3", false, 0),
			}},
		},
		"cpu-node": {},
	}, quotaManager: device.NewQuotaManager(), podManager: device.NewPodManager()}
	collector := ClusterManagerCollector{ClusterManager: &ClusterManager{}, metricsProvider: provider}
	if err := promtestutil.CollectAndCompare(collector, strings.NewReader(`
# HELP hami_node_tpu_chips TPU chip counts in HAMi's node inventory; eligible chips are healthy and not cordoned, reserved chips have HAMi reservations
# TYPE hami_node_tpu_chips gauge
hami_node_tpu_chips{accelerator="tpu-v5-lite-podslice",node="tpu-node",state="discovered",topology="2x2"} 4
hami_node_tpu_chips{accelerator="tpu-v5-lite-podslice",node="tpu-node",state="eligible",topology="2x2"} 2
hami_node_tpu_chips{accelerator="tpu-v5-lite-podslice",node="tpu-node",state="reserved",topology="2x2"} 1
`), "hami_node_tpu_chips"); err != nil {
		t.Fatal(err)
	}
}

type fakeMetricsProvider struct {
	nodeUsage      map[string]*allocator.NodeUsage
	reservedMemory map[string]map[string]int64
	quotaManager   *device.QuotaManager
	podManager     *device.PodManager
	isLeader       *bool
	isSynced       bool
	lastSyncTime   int64
	outcome        *versionmetrics.SchedulerOutcomeMetrics
}

func (f *fakeMetricsProvider) InspectReservedMemory() map[string]map[string]int64 {
	return f.reservedMemory
}

func (f *fakeMetricsProvider) InspectAllNodesUsage() *map[string]*allocator.NodeUsage {
	if f.isLeader != nil && !*f.isLeader {
		empty := make(map[string]*allocator.NodeUsage)
		return &empty
	}
	return &f.nodeUsage
}

func (f *fakeMetricsProvider) GetQuotaManager() *device.QuotaManager {
	return f.quotaManager
}

func (f *fakeMetricsProvider) InspectPods() []*device.PodInfo {
	return f.podManager.ListPodsInfo()
}

func (f *fakeMetricsProvider) IsLeader() bool {
	leader := true
	if f.isLeader != nil {
		leader = *f.isLeader
	}
	return leader
}

func (f *fakeMetricsProvider) IsSynced() bool {
	return f.isSynced
}

func (f *fakeMetricsProvider) LastSyncSuccessTime() int64 {
	return f.lastSyncTime
}

func (f *fakeMetricsProvider) GetAllocationMetrics() *versionmetrics.SchedulerOutcomeMetrics {
	return f.outcome
}

func TestSchedulerDescribeCollectSync(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()

	c := &ClusterManager{
		Zone:          "test-zone",
		LegacyMetrics: false,
	}

	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{
						Device: &device.DeviceUsage{
							ID:        "GPU-abc-123",
							Index:     0,
							Used:      2,
							Count:     4,
							Usedmem:   4096,
							Totalmem:  8192,
							Totalcore: 100,
							Usedcores: 50,
							Type:      "NVIDIA",
							Mode:      "hami-core",
						},
					},
				},
			},
		},
	}

	qm := device.NewQuotaManager()
	pm := device.NewPodManager()
	outcome := versionmetrics.NewSchedulerOutcomeMetrics()
	outcome.ObserveAllocation("filter", "NVIDIA")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
			UID:       k8stypes.UID("uid-123"),
		},
	}
	podDevices := device.PodDevices{
		"NVIDIA": device.PodSingleDevice{
			device.ContainerDevices{
				{
					UUID:      "GPU-abc-123",
					Type:      "NVIDIA",
					Usedmem:   2048,
					Usedcores: 25,
				},
			},
		},
	}
	pm.AddPod(pod, "node-1", podDevices)

	cc := ClusterManagerCollector{
		ClusterManager: c,
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: qm,
			podManager:   pm,
			outcome:      outcome,
		},
	}

	registerer := prometheus.WrapRegistererWith(prometheus.Labels{"zone": c.Zone}, reg)
	if err := registerer.Register(cc); err != nil {
		t.Fatalf("Failed to register ClusterManagerCollector (non-legacy): %v", err)
	}

	if _, err := reg.Gather(); err != nil {
		t.Errorf("Gather failed (non-legacy): %v", err)
	}
	if err := promtestutil.GatherAndCompare(reg, strings.NewReader(`
# HELP hami_scheduler_allocations_total Successful HAMi device allocations.
# TYPE hami_scheduler_allocations_total counter
hami_scheduler_allocations_total{device_type="NVIDIA",failure_reason="none",phase="filter",zone="test-zone"} 1
`), "hami_scheduler_allocations_total"); err != nil {
		t.Errorf("unexpected scheduler outcome metrics: %v", err)
	}

	regLegacy := prometheus.NewPedanticRegistry()
	cLegacy := &ClusterManager{
		Zone:          "test-zone-legacy",
		LegacyMetrics: true,
	}
	ccLegacy := ClusterManagerCollector{
		ClusterManager: cLegacy,
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: qm,
			podManager:   pm,
		},
	}

	if err := regLegacy.Register(ccLegacy); err != nil {
		t.Fatalf("Failed to register ClusterManagerCollector (legacy): %v", err)
	}
	if _, err := regLegacy.Gather(); err != nil {
		t.Errorf("Gather failed (legacy): %v", err)
	}
}

func TestMibToBytes(t *testing.T) {
	tests := []struct {
		name string
		mib  int64
		want float64
	}{
		{name: "zero", mib: 0, want: 0},
		{name: "one mebibyte", mib: 1, want: 1024 * 1024},
		{name: "typical device memory", mib: 16384, want: 16384 * 1024 * 1024},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := mibToBytes(tc.mib); got != tc.want {
				t.Errorf("mibToBytes(%d) = %v, want %v", tc.mib, got, tc.want)
			}
		})
	}
}

func TestNewDeviceMetaIndex(t *testing.T) {
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{Device: &device.DeviceUsage{ID: "AMD-1", Totalcore: 64, Type: "AMDGPU"}},
					{Device: &device.DeviceUsage{ID: "NVIDIA-1", Totalcore: 100, Type: "NVIDIA"}},
					// A nil device must be skipped rather than indexed.
					{Device: nil},
				},
			},
		},
		"node-2": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{Device: &device.DeviceUsage{ID: "AMD-2", Totalcore: 304, Type: "AMDGPU"}},
				},
			},
		},
	}

	index := newDeviceMetaIndex(&nodeUsage)

	tests := []struct {
		name           string
		uuid           string
		wantTotalcore  int64
		wantDeviceType string
		wantOk         bool
	}{
		{name: "found on first node", uuid: "AMD-1", wantTotalcore: 64, wantDeviceType: "AMDGPU", wantOk: true},
		{name: "found on second node", uuid: "AMD-2", wantTotalcore: 304, wantDeviceType: "AMDGPU", wantOk: true},
		{name: "non-AMD device", uuid: "NVIDIA-1", wantTotalcore: 100, wantDeviceType: "NVIDIA", wantOk: true},
		{name: "unknown device returns not ok", uuid: "missing", wantTotalcore: 0, wantDeviceType: "", wantOk: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			meta, ok := index[tc.uuid]
			if meta.totalcore != tc.wantTotalcore || meta.deviceType != tc.wantDeviceType || ok != tc.wantOk {
				t.Errorf("index[%q] = (%d, %q, %v), want (%d, %q, %v)",
					tc.uuid, meta.totalcore, meta.deviceType, ok, tc.wantTotalcore, tc.wantDeviceType, tc.wantOk)
			}
		})
	}

	if len(index) != 3 {
		t.Errorf("len(index) = %d, want 3 (nil devices must not be indexed)", len(index))
	}
}

func TestNewDeviceMetaIndexKeepsFirstEntryForDuplicateUUID(t *testing.T) {
	// The scan this replaced returned on its first match, so a repeated UUID
	// resolved to the first entry. Pin that within a single node's device list,
	// where the order is deterministic.
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{Device: &device.DeviceUsage{ID: "AMD-1", Totalcore: 64, Type: "AMDGPU"}},
					{Device: &device.DeviceUsage{ID: "AMD-1", Totalcore: 304, Type: "AMDGPU"}},
				},
			},
		},
	}

	meta, ok := newDeviceMetaIndex(&nodeUsage)["AMD-1"]
	if !ok || meta.totalcore != 64 {
		t.Errorf("index[\"AMD-1\"] = (%d, %v), want (64, true)", meta.totalcore, ok)
	}
}

func TestNewDeviceMetaIndexEmptySnapshot(t *testing.T) {
	nodeUsage := map[string]*allocator.NodeUsage{}
	if index := newDeviceMetaIndex(&nodeUsage); len(index) != 0 {
		t.Errorf("len(index) = %d, want 0 for an empty snapshot", len(index))
	}
}

func TestAMDCoreNormalizationResolvesDeviceOnAnotherNode(t *testing.T) {
	// The lookup this index replaced was node-agnostic: it resolved a UUID on any
	// node, not only the pod's NodeID. Pin that so an index keyed per node cannot
	// silently regress AMD normalization to the raw CU count (32) instead of 50.
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-2": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{
						Device: &device.DeviceUsage{
							ID:        "AMD-1",
							Index:     0,
							Count:     1,
							Totalmem:  192000,
							Totalcore: 64,
							Usedcores: 32,
							Type:      "AMDGPU",
							Mode:      "hami-core",
						},
					},
				},
			},
		},
	}

	pm := device.NewPodManager()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "amd-pod",
			Namespace: "default",
			UID:       k8stypes.UID("uid-amd-cross-node"),
		},
	}
	podDevices := device.PodDevices{
		"AMDGPU": device.PodSingleDevice{
			device.ContainerDevices{
				{
					UUID:      "AMD-1",
					Type:      "AMDGPU",
					Usedmem:   96000,
					Usedcores: 32,
				},
			},
		},
	}
	// The pod is recorded on node-1 while the device is advertised by node-2.
	pm.AddPod(pod, "node-1", podDevices)

	collector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{LegacyMetrics: false},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   pm,
		},
	}

	want := `
# HELP hami_vgpu_core_allocated_ratio vGPU core allocated from a pod
# TYPE hami_vgpu_core_allocated_ratio gauge
hami_vgpu_core_allocated_ratio{device_uuid="AMD-1",namespace="default",node="node-1",pod="amd-pod"} 50
`
	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_vgpu_core_allocated_ratio",
	); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

func TestContainerMetricsFallBackToRawValuesForUnknownDevice(t *testing.T) {
	// A pod may reference a device no node advertises (for example while a node
	// is being removed). The collector must still emit the container metric with
	// the raw, unnormalized core count rather than dropping or rewriting it.
	nodeUsage := map[string]*allocator.NodeUsage{}

	pm := device.NewPodManager()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "orphan-pod",
			Namespace: "default",
			UID:       k8stypes.UID("uid-orphan"),
		},
	}
	podDevices := device.PodDevices{
		"AMDGPU": device.PodSingleDevice{
			device.ContainerDevices{
				{
					UUID:      "AMD-unknown",
					Type:      "AMDGPU",
					Usedmem:   96000,
					Usedcores: 32,
				},
			},
		},
	}
	pm.AddPod(pod, "node-1", podDevices)

	collector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{LegacyMetrics: false},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   pm,
		},
	}

	want := `
# HELP hami_vgpu_core_allocated_ratio vGPU core allocated from a pod
# TYPE hami_vgpu_core_allocated_ratio gauge
hami_vgpu_core_allocated_ratio{device_uuid="AMD-unknown",namespace="default",node="node-1",pod="orphan-pod"} 32
`
	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_vgpu_core_allocated_ratio",
	); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

func TestAMDCoreAllocatedRatioNormalization(t *testing.T) {
	// Regression test for issue #2518: AMD stores physical compute-unit (CU)
	// counts in Usedcores, so a 50% request on a 64-CU device is stored as 32 CUs.
	// Both the container-level hami_vgpu_core_allocated_ratio and the node-level
	// hami_gpu_core_allocated_ratio must be normalized to 50, while legacy metrics
	// keep the raw CU count (32) for backward compatibility.
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{
						Device: &device.DeviceUsage{
							ID:        "AMD-1",
							Index:     0,
							Count:     1,
							Totalmem:  192000,
							Totalcore: 64,
							Usedcores: 32,
							Type:      "AMDGPU",
							Mode:      "hami-core",
						},
					},
				},
			},
		},
	}

	pm := device.NewPodManager()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "amd-pod",
			Namespace: "default",
			UID:       k8stypes.UID("uid-amd"),
		},
	}
	// A 50% core request on a 64-CU device is stored as 32 physical CUs.
	podDevices := device.PodDevices{
		"AMDGPU": device.PodSingleDevice{
			device.ContainerDevices{
				{
					UUID:      "AMD-1",
					Type:      "AMDGPU",
					Usedmem:   96000,
					Usedcores: 32,
				},
			},
		},
	}
	pm.AddPod(pod, "node-1", podDevices)

	newCollector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{LegacyMetrics: false},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   pm,
		},
	}

	// Non-legacy metrics: both node- and container-level core allocation ratios
	// are normalized to a percentage for AMD devices.
	newWant := `
# HELP hami_gpu_core_allocated_ratio Device core allocated for a certain GPU
# TYPE hami_gpu_core_allocated_ratio gauge
hami_gpu_core_allocated_ratio{device_index="0",device_type="AMDGPU",device_uuid="AMD-1",node="node-1"} 50
# HELP hami_vgpu_core_allocated_ratio vGPU core allocated from a pod
# TYPE hami_vgpu_core_allocated_ratio gauge
hami_vgpu_core_allocated_ratio{device_uuid="AMD-1",namespace="default",node="node-1",pod="amd-pod"} 50
`
	if err := promtestutil.CollectAndCompare(
		newCollector,
		strings.NewReader(newWant),
		"hami_gpu_core_allocated_ratio",
		"hami_vgpu_core_allocated_ratio",
	); err != nil {
		t.Fatalf("unexpected non-legacy collecting result:\n%s", err)
	}

	// Legacy metrics keep the raw CU count for backward compatibility.
	legacyCollector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{LegacyMetrics: true},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   pm,
		},
	}
	legacyWant := `
# HELP vGPUCoreAllocated vGPU core allocated from a pod
# TYPE vGPUCoreAllocated gauge
vGPUCoreAllocated{containeridx="0",deviceuuid="AMD-1",nodename="node-1",podname="amd-pod",podnamespace="default"} 32
`
	if err := promtestutil.CollectAndCompare(
		legacyCollector,
		strings.NewReader(legacyWant),
		"vGPUCoreAllocated",
	); err != nil {
		t.Fatalf("unexpected legacy collecting result:\n%s", err)
	}
}

func TestClusterManagerCollectorSkipsMemoryRatioWithNonPositiveTotalMemory(t *testing.T) {
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{
						Device: &device.DeviceUsage{
							ID:        "zero-memory",
							Index:     0,
							Totalmem:  0,
							Totalcore: 2,
							Type:      "AWSNeuron",
						},
					},
					{
						Device: &device.DeviceUsage{
							ID:        "negative-memory",
							Index:     1,
							Totalmem:  -1,
							Totalcore: 2,
							Type:      "test-device",
						},
					},
					{
						Device: &device.DeviceUsage{
							ID:        "normal-memory",
							Index:     2,
							Usedmem:   1,
							Totalmem:  4,
							Totalcore: 2,
							Type:      "NVIDIA",
						},
					},
				},
			},
		},
	}

	collector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{
			LegacyMetrics: true,
		},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   device.NewPodManager(),
		},
	}

	want := `
# HELP hami_gpu_core_limit_ratio Device core limit for a certain GPU
# TYPE hami_gpu_core_limit_ratio gauge
hami_gpu_core_limit_ratio{device_index="0",device_type="AWSNeuron",device_uuid="zero-memory",node="node-1"} 2
hami_gpu_core_limit_ratio{device_index="1",device_type="test-device",device_uuid="negative-memory",node="node-1"} 2
hami_gpu_core_limit_ratio{device_index="2",device_type="NVIDIA",device_uuid="normal-memory",node="node-1"} 2
# HELP hami_node_gpu_memory_allocated_ratio GPU memory allocated ratio on a certain GPU (0-1)
# TYPE hami_node_gpu_memory_allocated_ratio gauge
hami_node_gpu_memory_allocated_ratio{device_index="2",device_type="NVIDIA",device_uuid="normal-memory",node="node-1"} 0.25
# HELP nodeGPUMemoryPercentage GPU Memory Allocated Percentage on a certain GPU
# TYPE nodeGPUMemoryPercentage gauge
nodeGPUMemoryPercentage{deviceidx="2",deviceuuid="normal-memory",nodeid="node-1"} 0.25
`

	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_gpu_core_limit_ratio",
		"hami_node_gpu_memory_allocated_ratio",
		"nodeGPUMemoryPercentage",
	); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

func TestClusterManagerCollectorExposesDynamicMigRuntimeIdentity(t *testing.T) {
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{DeviceLists: []*policy.DeviceListsScore{{
				Device: &device.DeviceUsage{
					ID: "GPU-parent", Index: 0, Mode: "mig", Type: "NVIDIA",
					MigAllocationsInUse: []device.MigAllocation{{
						Profile: "2g.10gb", Placement: device.MigPlacement{Start: 0, Size: 2},
						MigUUID: "MIG-runtime", GPUInstanceID: 4, ComputeInstanceID: 0, RuntimeReady: true,
					}},
				},
			}}},
		},
	}
	collector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage: nodeUsage, quotaManager: device.NewQuotaManager(), podManager: device.NewPodManager(),
		},
	}

	want := `
# HELP hami_node_gpu_mig_instance_info Realized MIG instance identity and scheduler placement
# TYPE hami_node_gpu_mig_instance_info gauge
hami_node_gpu_mig_instance_info{compute_instance_id="0",device_index="0",device_uuid="GPU-parent",gpu_instance_id="4",mig_uuid="MIG-runtime",node="node-1",placement_size="2",placement_start="0",profile="2g.10gb"} 1
`
	if err := promtestutil.CollectAndCompare(collector, strings.NewReader(want), "hami_node_gpu_mig_instance_info"); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

func TestClusterManagerCollectorQuotaMetrics(t *testing.T) {
	// Regression coverage for collectQuotaMetrics: verify per-namespace quota
	// usage is exported as hami_resource_quota_used, and as legacy QuotaUsed
	// when LegacyMetrics is enabled.
	const (
		ns       = "team-a"
		memName  = "nvidia.com/gpumem"
		coreName = "nvidia.com/gpucore"
	)

	qm := device.NewQuotaManager()
	qm.Quotas[ns] = &device.DeviceQuota{
		memName:  &device.Quota{Used: 4096, Limit: 8192, LimitSet: true},
		coreName: &device.Quota{Used: 50, Limit: 100, LimitSet: true},
	}
	t.Cleanup(func() { delete(qm.Quotas, ns) })

	provider := &fakeMetricsProvider{
		nodeUsage:    map[string]*allocator.NodeUsage{},
		quotaManager: qm,
		podManager:   device.NewPodManager(),
	}

	t.Run("non-legacy", func(t *testing.T) {
		collector := ClusterManagerCollector{
			ClusterManager:  &ClusterManager{LegacyMetrics: false},
			metricsProvider: provider,
		}
		want := `
# HELP hami_resource_quota_limit resourcequota limit for a certain device
# TYPE hami_resource_quota_limit gauge
hami_resource_quota_limit{namespace="team-a",quota_name="nvidia.com/gpucore"} 100
hami_resource_quota_limit{namespace="team-a",quota_name="nvidia.com/gpumem"} 8192
# HELP hami_resource_quota_used resourcequota usage for a certain device
# TYPE hami_resource_quota_used gauge
hami_resource_quota_used{namespace="team-a",quota_name="nvidia.com/gpucore"} 50
hami_resource_quota_used{namespace="team-a",quota_name="nvidia.com/gpumem"} 4096
`
		if err := promtestutil.CollectAndCompare(
			collector,
			strings.NewReader(want),
			"hami_resource_quota_used",
			"hami_resource_quota_limit",
		); err != nil {
			t.Fatalf("unexpected non-legacy collecting result:\n%s", err)
		}
	})

	t.Run("legacy", func(t *testing.T) {
		collector := ClusterManagerCollector{
			ClusterManager:  &ClusterManager{LegacyMetrics: true},
			metricsProvider: provider,
		}
		want := `
# HELP QuotaUsed resourcequota usage for a certain device
# TYPE QuotaUsed gauge
QuotaUsed{quotaName="nvidia.com/gpucore",quotanamespace="team-a"} 50
QuotaUsed{quotaName="nvidia.com/gpumem",quotanamespace="team-a"} 4096
# HELP hami_resource_quota_limit resourcequota limit for a certain device
# TYPE hami_resource_quota_limit gauge
hami_resource_quota_limit{namespace="team-a",quota_name="nvidia.com/gpucore"} 100
hami_resource_quota_limit{namespace="team-a",quota_name="nvidia.com/gpumem"} 8192
# HELP hami_resource_quota_used resourcequota usage for a certain device
# TYPE hami_resource_quota_used gauge
hami_resource_quota_used{namespace="team-a",quota_name="nvidia.com/gpucore"} 50
hami_resource_quota_used{namespace="team-a",quota_name="nvidia.com/gpumem"} 4096
`
		if err := promtestutil.CollectAndCompare(
			collector,
			strings.NewReader(want),
			"hami_resource_quota_used",
			"hami_resource_quota_limit",
			"QuotaUsed",
		); err != nil {
			t.Fatalf("unexpected legacy collecting result:\n%s", err)
		}
	})
}

func TestClusterManagerCollectorQuotaUnconfiguredLimit(t *testing.T) {
	const (
		ns      = "team-b"
		memName = "nvidia.com/gpumem"
	)

	unconfQm := device.NewQuotaManager()
	unconfQm.Quotas[ns] = &device.DeviceQuota{
		memName: &device.Quota{Used: 1024, Limit: 0, LimitSet: false},
	}
	t.Cleanup(func() { delete(unconfQm.Quotas, ns) })

	unconfProvider := &fakeMetricsProvider{
		nodeUsage:    map[string]*allocator.NodeUsage{},
		quotaManager: unconfQm,
		podManager:   device.NewPodManager(),
	}
	collector := ClusterManagerCollector{
		ClusterManager:  &ClusterManager{LegacyMetrics: false},
		metricsProvider: unconfProvider,
	}
	want := `
# HELP hami_resource_quota_used resourcequota usage for a certain device
# TYPE hami_resource_quota_used gauge
hami_resource_quota_used{namespace="team-b",quota_name="nvidia.com/gpumem"} 1024
`
	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_resource_quota_used",
		"hami_resource_quota_limit",
	); err != nil {
		t.Fatalf("unexpected unconfigured limit collecting result:\n%s", err)
	}
}

func TestClusterManagerCollectorQuotaLimitScaledByMemoryFactor(t *testing.T) {
	const (
		ns       = "team-scaled"
		memName  = "nvidia.com/gpumem"
		coreName = "nvidia.com/gpucores"
	)

	prevDevices, prevTypes := device.DevicesMap, device.DevicesToHandle
	prevRequests, prevSupport := maps.Clone(device.InRequestDevices), maps.Clone(device.SupportDevices)
	t.Cleanup(func() {
		device.DevicesMap, device.DevicesToHandle = prevDevices, prevTypes
		device.InRequestDevices, device.SupportDevices = prevRequests, prevSupport
	})
	if err := config.InitDevicesWithConfig(&config.Config{NvidiaConfig: nvidia.NvidiaConfig{
		ResourceCountName:            "nvidia.com/gpu",
		ResourceMemoryName:           memName,
		ResourceMemoryPercentageName: "nvidia.com/gpumem-percentage",
		ResourceCoreName:             coreName,
		DefaultGPUNum:                1,
		MemoryFactor:                 1024,
	}}); err != nil {
		t.Fatalf("failed to initialize devices: %v", err)
	}

	qm := device.NewQuotaManager()
	rq := &corev1.ResourceQuota{}
	rq.Name = "gpu"
	rq.Namespace = ns
	rq.Spec.Hard = corev1.ResourceList{
		corev1.ResourceName("limits." + memName):  *resource.NewQuantity(10, resource.DecimalSI),
		corev1.ResourceName("limits." + coreName): *resource.NewQuantity(50, resource.DecimalSI),
	}
	qm.AddQuota(rq)
	t.Cleanup(func() {
		qm.DelQuota(rq)
		delete(qm.Quotas, ns)
	})

	provider := &fakeMetricsProvider{
		nodeUsage:    map[string]*allocator.NodeUsage{},
		quotaManager: qm,
		podManager:   device.NewPodManager(),
	}
	collector := ClusterManagerCollector{
		ClusterManager:  &ClusterManager{LegacyMetrics: false},
		metricsProvider: provider,
	}
	want := `
# HELP hami_resource_quota_limit resourcequota limit for a certain device
# TYPE hami_resource_quota_limit gauge
hami_resource_quota_limit{namespace="team-scaled",quota_name="nvidia.com/gpucores"} 50
hami_resource_quota_limit{namespace="team-scaled",quota_name="nvidia.com/gpumem"} 10240
`
	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_resource_quota_limit",
	); err != nil {
		t.Fatalf("unexpected scaled limit collecting result:\n%s", err)
	}
}

// TestSchedulerStateMetrics verifies that hami_scheduler_is_leader and
// hami_scheduler_cache_synced are emitted correctly for all combinations of
// leader and sync state.
func TestSchedulerStateMetrics(t *testing.T) {
	tests := []struct {
		name         string
		isLeader     bool
		isSynced     bool
		lastSync     int64
		wantLeader   float64
		wantSynced   float64
		wantLastSync int64
	}{
		{"leader and synced", true, true, 1794012015, 1, 1, 1794012015},
		{"leader but not synced", true, false, 0, 1, 0, 0},
		{"synced but not leader", false, true, 1794012015, 0, 1, 0},
		{"neither leader nor synced", false, false, 0, 0, 0, 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &ClusterManager{Zone: "test-zone", LegacyMetrics: false}
			provider := &fakeMetricsProvider{
				nodeUsage:    map[string]*allocator.NodeUsage{},
				quotaManager: device.NewQuotaManager(),
				podManager:   device.NewPodManager(),
				isLeader:     &tc.isLeader,
				isSynced:     tc.isSynced,
				lastSyncTime: tc.lastSync,
			}
			cc := ClusterManagerCollector{
				ClusterManager:  c,
				metricsProvider: provider,
			}

			if err := promtestutil.CollectAndCompare(
				cc,
				strings.NewReader(wantStr(tc.wantLeader, tc.wantSynced, tc.wantLastSync)),
				"hami_scheduler_is_leader",
				"hami_scheduler_cache_synced",
				"hami_scheduler_last_sync_success_timestamp_seconds",
			); err != nil {
				t.Errorf("case %q: unexpected metrics:\n%s", tc.name, err)
			}
		})
	}
}

// When the scheduler is not the leader, cluster usage metrics (node, quota,
// container, remote GPU) are not exported, only scheduler state and outcome
// metrics are emitted.
func TestClusterManagerCollector_NonLeaderSkipsClusterMetrics(t *testing.T) {
	c := &ClusterManager{Zone: "test-zone", LegacyMetrics: false}
	isLeader := false
	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{
						Device: &device.DeviceUsage{
							ID:        "GPU-1",
							Totalmem:  8192,
							Totalcore: 100,
							Type:      "NVIDIA",
						},
					},
				},
			},
		},
	}
	qm := device.NewQuotaManager()
	qm.Quotas["ns"] = &device.DeviceQuota{
		"hami.io/gpu": &device.Quota{Used: 1, Limit: 1, LimitSet: true},
	}
	t.Cleanup(func() { delete(qm.Quotas, "ns") })
	pm := device.NewPodManager()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "ns",
			UID:       k8stypes.UID("uid-1"),
		},
	}
	pm.AddPod(pod, "node-1", device.PodDevices{
		"NVIDIA": device.PodSingleDevice{
			device.ContainerDevices{{UUID: "GPU-1", Type: "NVIDIA", Usedmem: 4096, Usedcores: 50}},
		},
	})

	provider := &fakeMetricsProvider{
		nodeUsage:    nodeUsage,
		quotaManager: qm,
		podManager:   pm,
		isLeader:     &isLeader,
		isSynced:     true,
	}
	cc := ClusterManagerCollector{
		ClusterManager:  c,
		metricsProvider: provider,
	}

	// Verify scheduler state metric reports non-leader.
	if err := promtestutil.CollectAndCompare(
		cc,
		strings.NewReader(wantStr(0, 1, 0)),
		"hami_scheduler_is_leader",
		"hami_scheduler_cache_synced",
	); err != nil {
		t.Fatalf("unexpected state metrics: %v", err)
	}

	// Verify cluster usage metrics are not exported.
	ch := make(chan prometheus.Metric, 50)
	cc.Collect(ch)
	close(ch)
	for m := range ch {
		desc := m.Desc().String()
		if strings.Contains(desc, "hami_node_") || strings.Contains(desc, "hami_resource_quota_") ||
			strings.Contains(desc, "hami_vgpu_") || strings.Contains(desc, "hami_remote_gpu_") {
			t.Errorf("unexpected metric collected on follower: %s", desc)
		}
	}
}

// The lupine pool is handed to every client node, so the per-node metrics
// would list each remote card once per node. Those entries are dropped and the
// pool is exported once, by the server that owns each card.
func TestClusterManagerCollectorExportsRemoteGPUPoolOnce(t *testing.T) {
	remote := func() *device.DeviceUsage {
		return &device.DeviceUsage{ID: "gpu-a/GPU-1", Totalmem: 1024, Totalcore: 100, Type: remotegpu.RemoteGPUCommonWord, Health: true}
	}
	nodeUsage := map[string]*allocator.NodeUsage{
		"cpu-1": {Devices: policy.DeviceUsageList{DeviceLists: []*policy.DeviceListsScore{
			{Device: remote()},
			{Device: &device.DeviceUsage{ID: "GPU-local", Totalmem: 2048, Totalcore: 100, Usedmem: 512, Type: "NVIDIA", Mode: "hami-core"}},
		}}},
		"cpu-2": {Devices: policy.DeviceUsageList{DeviceLists: []*policy.DeviceListsScore{{Device: remote()}}}},
	}
	prev := remoteGPUPool
	remoteGPUPool = func() []remotegpu.PoolDevice {
		return []remotegpu.PoolDevice{
			{Server: "gpu-a", Endpoint: "10.0.0.5:14833", Reserved: true, Usedmem: 1024,
				Device: device.DeviceInfo{ID: "gpu-a/GPU-1", Index: 0, Devmem: 1024, Devcore: 100, Type: remotegpu.RemoteGPUCommonWord}},
			{Server: "gpu-a", Endpoint: "10.0.0.5:14833",
				Device: device.DeviceInfo{ID: "gpu-a/GPU-2", Index: 1, Devmem: 1024, Devcore: 100, Type: remotegpu.RemoteGPUCommonWord}},
		}
	}
	t.Cleanup(func() { remoteGPUPool = prev })
	prevServers := remoteGPUServers
	remoteGPUServers = func() []remotegpu.PoolServer {
		return []remotegpu.PoolServer{
			{Server: "gpu-a", Endpoint: "10.0.0.5:14833", Up: true, LastSuccess: time.Unix(1700000000, 0)},
			{Server: "gpu-b", Endpoint: "10.0.0.6:14833", LastSuccess: time.Unix(1700000100, 0)},
			{Server: "gpu-c", Endpoint: "10.0.0.7:14833"},
		}
	}
	t.Cleanup(func() { remoteGPUServers = prevServers })

	cc := ClusterManagerCollector{
		ClusterManager: &ClusterManager{Zone: "test-zone"},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   device.NewPodManager(),
		},
	}
	want := `
# HELP hami_gpu_memory_limit_bytes Device memory limit for a certain GPU
# TYPE hami_gpu_memory_limit_bytes gauge
hami_gpu_memory_limit_bytes{device_index="0",device_type="NVIDIA",device_uuid="GPU-local",node="cpu-1"} 2.147483648e+09
# HELP hami_node_gpu_overview GPU overview on a certain node
# TYPE hami_node_gpu_overview gauge
hami_node_gpu_overview{device_cores="100",device_index="0",device_memory_limit="2048",device_type="NVIDIA",device_uuid="GPU-local",node="cpu-1"} 5.36870912e+08
# HELP hami_remote_gpu_allocated 1 if a pod holds this lupine-served GPU, 0 if it is free
# TYPE hami_remote_gpu_allocated gauge
hami_remote_gpu_allocated{device_index="0",device_type="RemoteGPU",device_uuid="gpu-a/GPU-1",endpoint="10.0.0.5:14833",server="gpu-a"} 1
hami_remote_gpu_allocated{device_index="1",device_type="RemoteGPU",device_uuid="gpu-a/GPU-2",endpoint="10.0.0.5:14833",server="gpu-a"} 0
# HELP hami_remote_gpu_memory_limit_bytes Device memory limit for a lupine-served GPU
# TYPE hami_remote_gpu_memory_limit_bytes gauge
hami_remote_gpu_memory_limit_bytes{device_index="0",device_type="RemoteGPU",device_uuid="gpu-a/GPU-1",endpoint="10.0.0.5:14833",server="gpu-a"} 1.073741824e+09
hami_remote_gpu_memory_limit_bytes{device_index="1",device_type="RemoteGPU",device_uuid="gpu-a/GPU-2",endpoint="10.0.0.5:14833",server="gpu-a"} 1.073741824e+09
# HELP hami_remote_gpu_overview Memory allocated on a lupine-served GPU, with its server and capacity
# TYPE hami_remote_gpu_overview gauge
hami_remote_gpu_overview{device_cores="100",device_index="0",device_memory_limit="1024",device_type="RemoteGPU",device_uuid="gpu-a/GPU-1",endpoint="10.0.0.5:14833",server="gpu-a"} 1.073741824e+09
hami_remote_gpu_overview{device_cores="100",device_index="1",device_memory_limit="1024",device_type="RemoteGPU",device_uuid="gpu-a/GPU-2",endpoint="10.0.0.5:14833",server="gpu-a"} 0
# HELP hami_remote_gpu_server_last_scrape_success_timestamp_seconds Time of the scheduler's last successful read of a lupine server's /metrics
# TYPE hami_remote_gpu_server_last_scrape_success_timestamp_seconds gauge
hami_remote_gpu_server_last_scrape_success_timestamp_seconds{endpoint="10.0.0.5:14833",server="gpu-a"} 1.7e+09
hami_remote_gpu_server_last_scrape_success_timestamp_seconds{endpoint="10.0.0.6:14833",server="gpu-b"} 1.7000001e+09
# HELP hami_remote_gpu_server_up 1 if the scheduler's last read of a lupine server's /metrics succeeded with NVML up, 0 otherwise; reported once the server has answered
# TYPE hami_remote_gpu_server_up gauge
hami_remote_gpu_server_up{endpoint="10.0.0.5:14833",server="gpu-a"} 1
hami_remote_gpu_server_up{endpoint="10.0.0.6:14833",server="gpu-b"} 0
`
	if err := promtestutil.CollectAndCompare(cc, strings.NewReader(want),
		"hami_node_gpu_overview", "hami_gpu_memory_limit_bytes",
		"hami_remote_gpu_allocated", "hami_remote_gpu_memory_limit_bytes", "hami_remote_gpu_overview",
		"hami_remote_gpu_server_up", "hami_remote_gpu_server_last_scrape_success_timestamp_seconds",
	); err != nil {
		t.Errorf("unexpected metrics:\n%s", err)
	}
}

// Without the remote-gpu backend configured the collector reports nothing for
// the pool and does not fail the scrape.
func TestRemoteGPUPoolAbsentWhenBackendNotConfigured(t *testing.T) {
	if got := remoteGPUPool(); got != nil {
		t.Errorf("expected no pool without the backend, got %v", got)
	}
	if got := remoteGPUServers(); got != nil {
		t.Errorf("expected no servers without the backend, got %v", got)
	}
	// Every scheduler scrapes this, remote GPUs or not.
	ch := make(chan prometheus.Metric, 1)
	if allocs := testing.AllocsPerRun(10, func() { ClusterManagerCollector{}.collectRemoteGPUMetrics(ch) }); allocs != 0 {
		t.Errorf("collecting without the backend allocated %v times", allocs)
	}
}

// wantStr builds the expected Prometheus text for the scheduler state metrics
// given the expected gauge values (0.0 or 1.0) and the last sync time, which is
// left out when it is 0.
func wantStr(leaderVal, syncedVal float64, lastSync int64) string {
	want := strings.Join([]string{
		`# HELP hami_scheduler_cache_synced 1 if the scheduler's internal node/device cache is fully synced, 0 otherwise.`,
		`# TYPE hami_scheduler_cache_synced gauge`,
		strings.Join([]string{`hami_scheduler_cache_synced`, formatFloat(syncedVal)}, " "),
		`# HELP hami_scheduler_is_leader 1 if this scheduler instance is the current leader, 0 otherwise.`,
		`# TYPE hami_scheduler_is_leader gauge`,
		strings.Join([]string{`hami_scheduler_is_leader`, formatFloat(leaderVal)}, " "),
		"",
	}, "\n")
	if lastSync > 0 {
		want += strings.Join([]string{
			`# HELP hami_scheduler_last_sync_success_timestamp_seconds Timestamp of the last successful sync of the scheduler's internal node/device cache.`,
			`# TYPE hami_scheduler_last_sync_success_timestamp_seconds gauge`,
			strings.Join([]string{`hami_scheduler_last_sync_success_timestamp_seconds`, strconv.FormatInt(lastSync, 10)}, " "),
			"",
		}, "\n")
	}
	return want
}

func formatFloat(v float64) string {
	if v == 0 {
		return "0"
	}
	return "1"
}

func TestCoreMaskMetricsCountCores(t *testing.T) {
	// Tecorigin keeps core bit masks in Totalcore and Usedcores. A 4-core card
	// (0b1111) with cores 2 and 3 in use (0b1100) is half allocated, so its core
	// metrics must read 100 and 50 like any other device, not 15 and 12.
	prevDevices := device.DevicesMap
	t.Cleanup(func() { device.DevicesMap = prevDevices })
	device.DevicesMap = map[string]device.Devices{
		tecorigin.TecoDevice: tecorigin.InitTecoDevice(tecorigin.TecoConfig{}),
	}

	nodeUsage := map[string]*allocator.NodeUsage{
		"node-1": {
			Devices: policy.DeviceUsageList{
				DeviceLists: []*policy.DeviceListsScore{
					{
						Device: &device.DeviceUsage{
							ID:           "teco-0",
							Count:        4,
							Used:         2,
							Totalmem:     1024,
							Totalcore:    0b1111,
							Usedcores:    0b1100,
							Type:         tecorigin.TecoCommonWord,
							DeviceVendor: tecorigin.TecoCommonWord,
						},
					},
				},
			},
		},
	}

	pm := device.NewPodManager()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "teco-pod", Namespace: "default", UID: k8stypes.UID("uid-teco")},
	}
	pm.AddPod(pod, "node-1", device.PodDevices{
		tecorigin.TecoDevice: device.PodSingleDevice{
			device.ContainerDevices{
				{UUID: "teco-0", Type: tecorigin.TecoDevice, Usedcores: 0b1100},
			},
		},
	})

	collector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{LegacyMetrics: false},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    nodeUsage,
			quotaManager: device.NewQuotaManager(),
			podManager:   pm,
		},
	}

	want := `
# HELP hami_gpu_core_allocated_ratio Device core allocated for a certain GPU
# TYPE hami_gpu_core_allocated_ratio gauge
hami_gpu_core_allocated_ratio{device_index="0",device_type="Tecorigin",device_uuid="teco-0",node="node-1"} 50
# HELP hami_gpu_core_limit_ratio Device core limit for a certain GPU
# TYPE hami_gpu_core_limit_ratio gauge
hami_gpu_core_limit_ratio{device_index="0",device_type="Tecorigin",device_uuid="teco-0",node="node-1"} 100
# HELP hami_vgpu_core_allocated_ratio vGPU core allocated from a pod
# TYPE hami_vgpu_core_allocated_ratio gauge
hami_vgpu_core_allocated_ratio{device_uuid="teco-0",namespace="default",node="node-1",pod="teco-pod"} 50
`
	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_gpu_core_allocated_ratio",
		"hami_gpu_core_limit_ratio",
		"hami_vgpu_core_allocated_ratio",
	); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

func TestCoreMaskMetricsSkipUnknownDevice(t *testing.T) {
	// The pod still holds a Tecorigin card, but the card's node is no longer in
	// the snapshot (the node was removed before its pods). Without the card's
	// capacity the mask 0b1100 cannot be turned into a percentage, so no core
	// sample is reported for the container, while memory still is.
	prevDevices := device.DevicesMap
	t.Cleanup(func() { device.DevicesMap = prevDevices })
	device.DevicesMap = map[string]device.Devices{
		tecorigin.TecoDevice: tecorigin.InitTecoDevice(tecorigin.TecoConfig{}),
	}

	pm := device.NewPodManager()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "teco-pod", Namespace: "default", UID: k8stypes.UID("uid-teco")},
	}
	pm.AddPod(pod, "node-gone", device.PodDevices{
		tecorigin.TecoDevice: device.PodSingleDevice{
			device.ContainerDevices{
				{UUID: "teco-0", Type: tecorigin.TecoDevice, Usedmem: 256, Usedcores: 0b1100},
			},
		},
	})

	collector := ClusterManagerCollector{
		ClusterManager: &ClusterManager{LegacyMetrics: false},
		metricsProvider: &fakeMetricsProvider{
			nodeUsage:    map[string]*allocator.NodeUsage{},
			quotaManager: device.NewQuotaManager(),
			podManager:   pm,
		},
	}

	want := `
# HELP hami_vgpu_memory_allocated_bytes vGPU memory allocated from a pod
# TYPE hami_vgpu_memory_allocated_bytes gauge
hami_vgpu_memory_allocated_bytes{device_uuid="teco-0",namespace="default",node="node-gone",pod="teco-pod"} 2.68435456e+08
`
	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_vgpu_core_allocated_ratio",
		"hami_vgpu_memory_allocated_bytes",
	); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

func TestCollectReservedMemoryMetric(t *testing.T) {
	provider := &fakeMetricsProvider{
		nodeUsage: map[string]*allocator.NodeUsage{
			"node-1": {
				Node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}},
				Devices: policy.DeviceUsageList{
					DeviceLists: []*policy.DeviceListsScore{
						{
							Device: &device.DeviceUsage{
								ID:        "gpu-0",
								Index:     0,
								Type:      "NVIDIA",
								Totalmem:  16384,
								Count:     10,
								Totalcore: 100,
								Health:    true,
							},
						},
						{
							Device: &device.DeviceUsage{
								ID:        "gpu-1",
								Index:     1,
								Type:      "NVIDIA",
								Totalmem:  16384,
								Count:     10,
								Totalcore: 100,
								Health:    true,
							},
						},
					},
				},
			},
		},
		reservedMemory: map[string]map[string]int64{
			"node-1": {
				"gpu-0": 4096,
			},
		},
		quotaManager: device.NewQuotaManager(),
		podManager:   device.NewPodManager(),
	}

	collector := ClusterManagerCollector{
		ClusterManager:  &ClusterManager{LegacyMetrics: false},
		metricsProvider: provider,
	}

	want := `
# HELP hami_gpu_memory_reserved_bytes Device memory held by active Held GPUReservations for a certain GPU
# TYPE hami_gpu_memory_reserved_bytes gauge
hami_gpu_memory_reserved_bytes{device_index="0",device_type="NVIDIA",device_uuid="gpu-0",node="node-1"} 4.294967296e+09
`

	if err := promtestutil.CollectAndCompare(
		collector,
		strings.NewReader(want),
		"hami_gpu_memory_reserved_bytes",
	); err != nil {
		t.Fatalf("unexpected collecting result:\n%s", err)
	}
}

// useCordonTestBackends registers the three backends that implement
// device.CordonAware and one, tecorigin, that does not.
func useCordonTestBackends(t *testing.T) {
	t.Helper()
	prevDevices := device.DevicesMap
	t.Cleanup(func() { device.DevicesMap = prevDevices })
	device.DevicesMap = map[string]device.Devices{
		nvidia.NvidiaGPUDevice:    &nvidia.NvidiaGPUDevices{},
		amd.AMDCommonWord:         &amd.AMDDevices{},
		googletpu.GoogleTPUDevice: &googletpu.GoogleTPUDevices{},
		tecorigin.TecoDevice:      tecorigin.InitTecoDevice(tecorigin.TecoConfig{}),
	}
}

// cordonTestUsage builds a node snapshot with the given hami.io/device-cordon
// value and devices.
func cordonTestUsage(cordon string, devices ...*device.DeviceUsage) *allocator.NodeUsage {
	lists := make([]*policy.DeviceListsScore, 0, len(devices))
	for _, d := range devices {
		lists = append(lists, &policy.DeviceListsScore{Device: d})
	}
	return &allocator.NodeUsage{
		Node: &corev1.Node{ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{common.DeviceCordonAnnotation: cordon},
		}},
		Devices: policy.DeviceUsageList{DeviceLists: lists},
	}
}

func cordonTestDevice(id string, index uint, vendor, deviceType string) *device.DeviceUsage {
	return &device.DeviceUsage{ID: id, Index: index, DeviceVendor: vendor, Type: deviceType, Health: true}
}

const cordonedMetricHeader = `
# HELP hami_gpu_cordoned Whether a certain GPU is cordoned with the hami.io/device-cordon node annotation (1 = cordoned, 0 = not cordoned)
# TYPE hami_gpu_cordoned gauge
`

func TestGPUCordonedMetric(t *testing.T) {
	useCordonTestBackends(t)

	// The NVIDIA and TPU device types differ from their vendor, as they do on
	// real nodes, so the backend has to be chosen by DeviceVendor.
	provider := &fakeMetricsProvider{
		nodeUsage: map[string]*allocator.NodeUsage{
			"nvidia-node": cordonTestUsage(" GPU-1 ,teco-0,GPU-absent",
				cordonTestDevice("GPU-0", 0, nvidia.NvidiaGPUDevice, "NVIDIA-Tesla T4"),
				cordonTestDevice("GPU-1", 1, nvidia.NvidiaGPUDevice, "NVIDIA-Tesla T4"),
				cordonTestDevice("teco-0", 0, tecorigin.TecoDevice, tecorigin.TecoCommonWord),
				cordonTestDevice("other-0", 0, "unregistered", "unregistered"),
			),
			"amd-node": cordonTestUsage("amd-0",
				cordonTestDevice("amd-0", 0, amd.AMDCommonWord, amd.AMDDevice),
				cordonTestDevice("amd-1", 1, amd.AMDCommonWord, amd.AMDDevice),
			),
			"tpu-node": cordonTestUsage("chip-1",
				cordonTestDevice("chip-0", 0, googletpu.GoogleTPUDevice, "TPU-v5-lite"),
				cordonTestDevice("chip-1", 1, googletpu.GoogleTPUDevice, "TPU-v5-lite"),
			),
			// A cordon list applies only to its own node's devices.
			"empty-node": cordonTestUsage("GPU-0"),
			"cpu-node":   {},
		},
		quotaManager: device.NewQuotaManager(),
		podManager:   device.NewPodManager(),
	}
	collector := ClusterManagerCollector{ClusterManager: &ClusterManager{}, metricsProvider: provider}

	if err := promtestutil.CollectAndCompare(collector, strings.NewReader(cordonedMetricHeader+`
hami_gpu_cordoned{device_index="0",device_type="AMD",device_uuid="amd-0",node="amd-node"} 1
hami_gpu_cordoned{device_index="0",device_type="NVIDIA-Tesla T4",device_uuid="GPU-0",node="nvidia-node"} 0
hami_gpu_cordoned{device_index="0",device_type="TPU-v5-lite",device_uuid="chip-0",node="tpu-node"} 0
hami_gpu_cordoned{device_index="1",device_type="AMD",device_uuid="amd-1",node="amd-node"} 0
hami_gpu_cordoned{device_index="1",device_type="NVIDIA-Tesla T4",device_uuid="GPU-1",node="nvidia-node"} 1
hami_gpu_cordoned{device_index="1",device_type="TPU-v5-lite",device_uuid="chip-1",node="tpu-node"} 1
`), "hami_gpu_cordoned"); err != nil {
		t.Fatal(err)
	}

	// Alerting rules join the two metrics, so each cordon series must carry the
	// same labels as the memory limit series of its device.
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(collector)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	series := make(map[string]map[string]map[string]string)
	for _, family := range families {
		byDevice := make(map[string]map[string]string)
		for _, metric := range family.GetMetric() {
			labels := make(map[string]string)
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			byDevice[labels["device_uuid"]] = labels
		}
		series[family.GetName()] = byDevice
	}
	for uuid, labels := range series["hami_gpu_cordoned"] {
		if limit := series["hami_gpu_memory_limit_bytes"][uuid]; !maps.Equal(labels, limit) {
			t.Errorf("labels of %s: hami_gpu_cordoned %v, hami_gpu_memory_limit_bytes %v", uuid, labels, limit)
		}
	}
}

// The metric is rebuilt from the snapshot on every scrape, so a cordon change
// replaces the value and a removed device or node leaves no series behind.
func TestGPUCordonedMetricChanges(t *testing.T) {
	useCordonTestBackends(t)

	gpu0 := cordonTestDevice("GPU-0", 0, nvidia.NvidiaGPUDevice, nvidia.NvidiaGPUDevice)
	gpu1 := cordonTestDevice("GPU-1", 1, nvidia.NvidiaGPUDevice, nvidia.NvidiaGPUDevice)
	provider := &fakeMetricsProvider{
		quotaManager: device.NewQuotaManager(),
		podManager:   device.NewPodManager(),
	}
	collector := ClusterManagerCollector{ClusterManager: &ClusterManager{}, metricsProvider: provider}

	gpu0Series := `hami_gpu_cordoned{device_index="0",device_type="NVIDIA",device_uuid="GPU-0",node="node-1"} `
	gpu1Series := `hami_gpu_cordoned{device_index="1",device_type="NVIDIA",device_uuid="GPU-1",node="node-1"} `
	for _, step := range []struct {
		name  string
		nodes map[string]*allocator.NodeUsage
		want  string
	}{
		{
			name:  "uncordoned",
			nodes: map[string]*allocator.NodeUsage{"node-1": cordonTestUsage("", gpu0, gpu1)},
			want:  cordonedMetricHeader + gpu0Series + "0\n" + gpu1Series + "0\n",
		},
		{
			name:  "cordoned",
			nodes: map[string]*allocator.NodeUsage{"node-1": cordonTestUsage("GPU-0,GPU-1", gpu0, gpu1)},
			want:  cordonedMetricHeader + gpu0Series + "1\n" + gpu1Series + "1\n",
		},
		{
			name:  "one uncordoned",
			nodes: map[string]*allocator.NodeUsage{"node-1": cordonTestUsage("GPU-1", gpu0, gpu1)},
			want:  cordonedMetricHeader + gpu0Series + "0\n" + gpu1Series + "1\n",
		},
		{
			name:  "cordoned device removed",
			nodes: map[string]*allocator.NodeUsage{"node-1": cordonTestUsage("GPU-1", gpu0)},
			want:  cordonedMetricHeader + gpu0Series + "0\n",
		},
		{
			name:  "node removed",
			nodes: map[string]*allocator.NodeUsage{},
			want:  "",
		},
	} {
		provider.nodeUsage = step.nodes
		if err := promtestutil.CollectAndCompare(collector, strings.NewReader(step.want), "hami_gpu_cordoned"); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
	}
}
