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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/Project-HAMi/HAMi/pkg/util"
	"github.com/Project-HAMi/HAMi/pkg/util/nodelock"
)

func TestRecoverInterruptedDelivery(t *testing.T) {
	for _, tc := range []string{"owned", "other-lock", "recreated", "new-attempt"} {
		t.Run(tc, func(t *testing.T) {
			p, _, old := setup(t)
			old.Namespace, old.Name, old.ResourceVersion = "default", "worker", "1"
			old.Annotations = map[string]string{util.AssignedNodeAnnotations: "a", util.AllocationIDAnnotation: "previous", "user-key": "keep"}
			live := old.DeepCopy()
			owner := old.DeepCopy()
			switch tc {
			case "other-lock":
				owner.Name = "new"
			case "recreated":
				live.UID = "new"
			case "new-attempt":
				live.Annotations[util.AllocationIDAnnotation] = "new"
			}
			lock := nodelock.GenerateNodeLockKeyByPod(owner)
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: "node", ResourceVersion: "1", Annotations: map[string]string{nodelock.NodeLockKey: lock}}}
			p.client = fake.NewClientset(node, live)
			err := p.recoverOne(t.Context(), old)
			if tc == "new-attempt" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			current, err := p.client.CoreV1().Pods(old.Namespace).Get(t.Context(), old.Name, metav1.GetOptions{})
			require.NoError(t, err)
			updated, err := p.client.CoreV1().Nodes().Get(t.Context(), "a", metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "keep", current.Annotations["user-key"])
			if tc == "owned" || tc == "other-lock" {
				require.NotContains(t, current.Annotations, util.AssignedNodeAnnotations)
			} else {
				require.Equal(t, live.Annotations, current.Annotations)
			}
			if tc == "owned" {
				require.NotContains(t, updated.Annotations, nodelock.NodeLockKey)
			} else {
				require.Equal(t, lock, updated.Annotations[nodelock.NodeLockKey])
			}
		})
	}
}
