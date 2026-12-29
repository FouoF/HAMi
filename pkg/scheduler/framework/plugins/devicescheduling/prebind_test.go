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
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/util"
)

func (b *backend) LockNode(*corev1.Node, *corev1.Pod) error        { b.locks.Add(1); return nil }
func (b *backend) ReleaseNodeLock(*corev1.Node, *corev1.Pod) error { b.locks.Add(-1); return nil }
func (*backend) PatchAnnotations(_ *corev1.Pod, out *map[string]string, devices device.PodDevices) map[string]string {
	(*out)["test.io/assigned"] = device.EncodePodSingleDevice(devices[vendor])
	return *out
}

func prepareBinding(t *testing.T) (*Plugin, *backend, *corev1.Pod, *cycle, *fake.Clientset) {
	p, b, pod := setup(t)
	pod.Name = "job"
	pod.Namespace = "ns"
	pod.ResourceVersion = "123"
	client := fake.NewClientset(pod.DeepCopy())
	p.client = client
	state := &cycle{}
	_, st := p.PreFilter(t.Context(), state, pod, nil)
	require.Nil(t, st)
	require.Nil(t, p.Filter(t.Context(), state, pod, testNode{name: "a"}))
	require.Nil(t, p.Reserve(t.Context(), state, pod, "a"))
	require.Zero(t, b.locks.Load())
	t.Cleanup(func() { p.allocations.Delete(pod.UID) })
	pod.Spec.NodeName = "a"
	return p, b, pod, state, client
}

func TestBindingOutcome(t *testing.T) {
	for _, bound := range []bool{false, true} {
		t.Run(map[bool]string{true: "bound despite timeout", false: "unbound"}[bound], func(t *testing.T) {
			p, b, pod, state, client := prepareBinding(t)
			ctx := t.Context()
			var patch []byte
			client.PrependReactor("patch", "pods", func(a clienttesting.Action) (bool, runtime.Object, error) {
				action, ok := a.(clienttesting.PatchAction)
				require.True(t, ok)
				patch = action.GetPatch()
				return false, nil, nil
			})
			_, status := p.PreBindPreFlight(ctx, state, pod, "a")
			require.Nil(t, status)
			require.Nil(t, p.PreBind(ctx, state, pod, "a"))
			require.Empty(t, pod.Annotations)
			require.EqualValues(t, 1, b.locks.Load())
			var metadata struct{ Metadata metav1.ObjectMeta }
			require.NoError(t, json.Unmarshal(patch, &metadata))
			require.Equal(t, pod.UID, metadata.Metadata.UID)
			require.Equal(t, "123", metadata.Metadata.ResourceVersion)
			pods := client.CoreV1().Pods(pod.Namespace)
			written, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "a", written.Annotations[util.AssignedNodeAnnotations])
			require.Equal(t, p.allocations.Lookup(pod.UID).Attempt, written.Annotations[util.AllocationIDAnnotation])
			require.Contains(t, written.Annotations["test.io/assigned"], "a-0")
			require.EqualValues(t, 1, b.fits.Load())
			if bound {
				written.Spec.NodeName = "a"
				_, err = pods.Update(ctx, written, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			p.Unreserve(ctx, state, pod, "a")
			p.Unreserve(ctx, state, pod, "a")
			final, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if bound {
				require.True(t, p.allocations.Lookup(pod.UID).Bound)
				require.EqualValues(t, 1, b.locks.Load())
				require.Contains(t, final.Annotations, "test.io/assigned")
			} else {
				require.Nil(t, p.allocations.Lookup(pod.UID))
				require.Zero(t, b.locks.Load())
				require.NotContains(t, final.Annotations, "test.io/assigned")
				require.NotContains(t, final.Labels, util.AssignedNodeAnnotations)
			}
		})
	}
}

func TestUncertainBindingRemainsCharged(t *testing.T) {
	p, b, pod, state, client := prepareBinding(t)
	require.Nil(t, p.PreBind(t.Context(), state, pod, "a"))
	client.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("unreachable") })
	d, err := readState[*delivery](state, deliveryKey)
	require.NoError(t, err)
	require.Error(t, p.reconcile(t.Context(), d))
	p.Unreserve(t.Context(), state, pod, "a")
	require.True(t, p.allocations.Lookup(pod.UID).Uncertain)
	next := pod.DeepCopy()
	next.UID = "later"
	trial := &cycle{}
	_, st := p.PreFilter(t.Context(), trial, next, nil)
	require.Nil(t, st)
	require.Nil(t, p.Filter(t.Context(), trial, next, testNode{name: "a"}))
	candidate, err := readState[*candidate](trial, candidateKey("a"))
	require.NoError(t, err)
	require.EqualValues(t, 1, candidate.before.Devices.DeviceLists[0].Device.Used)
	require.NotNil(t, p.allocations.Lookup(pod.UID))
	require.EqualValues(t, 1, b.locks.Load())
}

func TestPreBindRejectsRecreatedPod(t *testing.T) {
	p, b, pod, state, client := prepareBinding(t)
	current := pod.DeepCopy()
	current.UID = "replacement"
	current.Spec.NodeName = ""
	client.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) { return true, current, nil })
	require.Equal(t, fwk.Error, p.PreBind(t.Context(), state, pod, "a").Code())
	p.Unreserve(t.Context(), state, pod, "a")
	require.Zero(t, b.locks.Load())
	require.Nil(t, p.allocations.Lookup(pod.UID))
	for _, action := range client.Actions() {
		require.NotEqual(t, "patch", action.GetVerb())
	}
}
