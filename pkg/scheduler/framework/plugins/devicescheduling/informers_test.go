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
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
)

func TestQuotaWarnings(t *testing.T) {
	p, _ := setupNvidia(t)
	recorder := events.NewFakeRecorder(10)
	p.recorder = recorder
	handlers := p.quotaHandlers()
	q := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "test", UID: "first"},
		Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
			"limits.nvidia.com/gpu":    resource.MustParse("1"),
			"limits.nvidia.com/gpumem": resource.MustParse("1024"),
		}},
	}
	const warning = "Warning QuotaKeyNotEnforced limits.nvidia.com/gpu is not enforced; use requests.nvidia.com/gpu to limit the device count"
	check := func() {
		t.Helper()
		require.Len(t, recorder.Events, 1)
		require.Equal(t, warning, <-recorder.Events)
	}
	handlers.OnAdd(q, true)
	check()
	status := q.DeepCopy()
	status.Status.Used = corev1.ResourceList{"limits.nvidia.com/gpu": resource.MustParse("1")}
	handlers.OnUpdate(q, status)
	handlers.OnUpdate(status, status)
	require.Empty(t, recorder.Events)

	replacement := status.DeepCopy()
	replacement.UID = "second"
	handlers.OnUpdate(status, replacement)
	check()
	changed := replacement.DeepCopy()
	changed.Spec.Hard["limits.nvidia.com/gpu"] = resource.MustParse("2")
	handlers.OnUpdate(replacement, changed)
	check()
	fixed := changed.DeepCopy()
	delete(fixed.Spec.Hard, "limits.nvidia.com/gpu")
	fixed.Spec.Hard["requests.nvidia.com/gpu"] = resource.MustParse("2")
	handlers.OnUpdate(changed, fixed)
	require.Empty(t, recorder.Events)
}
