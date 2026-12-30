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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	fwk "k8s.io/kube-scheduler/framework"

	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
)

type reservationStartupHandle struct {
	fwk.Handle
	factory informers.SharedInformerFactory
	client  kubernetes.Interface
	host    string
}

func (h reservationStartupHandle) KubeConfig() *rest.Config { return &rest.Config{Host: h.host} }
func (h reservationStartupHandle) SharedInformerFactory() informers.SharedInformerFactory {
	return h.factory
}
func (h reservationStartupHandle) ClientSet() kubernetes.Interface { return h.client }
func (h reservationStartupHandle) ProfileName() string             { return "hami-scheduler" }
func (h reservationStartupHandle) EventRecorder() events.EventRecorderLogger {
	return events.NewFakeRecorder(10)
}

func TestGPUReservationStartup(t *testing.T) {
	old := config.GPUReservations
	config.GPUReservations = true
	t.Cleanup(func() { config.GPUReservations = old })

	// Allow the startup probe, but hold the initial reservation list until
	// the core informers have synced. Exercise the real reconciliation loop
	// under -race while NewWithHandle registers the recovery gate.
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") != "1" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			_, _ = fmt.Fprintln(w, `{"type":"BOOKMARK","object":{"apiVersion":"hami.io/v1alpha1","kind":"GPUReservation","metadata":{"resourceVersion":"1","annotations":{"k8s.io/initial-events-end":"true"}}}}`)
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
			return
		}
		_, _ = fmt.Fprintln(w, `{"apiVersion":"hami.io/v1alpha1","kind":"GPUReservationList","metadata":{"resourceVersion":"1"},"items":[]}`)
	}))
	defer srv.Close()

	client := fake.NewClientset()
	factory := informers.NewSharedInformerFactory(client, 30*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer factory.Shutdown()
	defer cancel()
	h := reservationStartupHandle{client: client, factory: factory, host: srv.URL}
	noVictims := func(fwk.PodGroupCycleState, []fwk.NodeInfo) (map[k8stypes.UID]*corev1.Pod, error) { return nil, nil }
	p, err := NewWithHandle(ctx, h, noVictims, DefaultPlacementLimits())
	require.NoError(t, err)
	factory.Start(ctx.Done())
	require.NoError(t, factory.WaitForCacheSyncWithContext(ctx).AsError())
	require.False(t, p.Ready(), "still waiting for GPUReservations")
	close(release)
	require.Eventually(t, p.Ready, 5*time.Second, 10*time.Millisecond)
}
