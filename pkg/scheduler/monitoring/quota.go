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

package monitoring

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	"github.com/Project-HAMi/HAMi/pkg/device"
)

const QuotaKeyNotEnforced = "QuotaKeyNotEnforced"

// QuotaWarnings reports ineffective limits on creation, replacement or a
// change to spec.hard. Status updates and informer resyncs must not warn again.
func QuotaWarnings(previous, current *corev1.ResourceQuota) []string {
	if previous != nil && previous.UID == current.UID && equality.Semantic.DeepEqual(previous.Spec.Hard, current.Spec.Hard) {
		return nil
	}
	var warnings []string
	for _, limit := range device.UnenforcedLimits(current) {
		hint := "HAMi enforces only device memory and core resources"
		if limit.Count {
			hint = fmt.Sprintf("use requests.%s to limit the device count", limit.Resource)
		}
		warnings = append(warnings, fmt.Sprintf("limits.%s is not enforced; %s", limit.Resource, hint))
	}
	return warnings
}
