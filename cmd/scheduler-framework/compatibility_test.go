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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/kubernetes/pkg/features"
)

func TestDiscoverCompatibility(t *testing.T) {
	const resize = "InPlacePodVerticalScalingSchedulerPreemption"
	const placement = "GenericWorkload=true,TopologyAwareWorkloadScheduling=true"
	for _, tc := range []struct {
		name, server, target, gates string
		taints, groups              bool
		fail                        string
		wantResize                  bool
	}{
		{name: "1.34", server: "v1.34.0", target: "auto"},
		{name: "1.35 vendor suffix", server: "v1.35.2-aks.1", target: "auto"},
		{name: "1.36", server: "v1.36.0", target: "auto"},
		{name: "1.37", server: "v1.37.2", target: "auto", taints: true, groups: true, gates: placement},
		{name: "1.38", server: "v1.38.0", target: "auto", taints: true, groups: true, gates: placement, wantResize: true},
		{name: "manual target still discovers real APIs", target: "1.34", taints: true},
		{name: "explicitly disabled", target: "1.38.1", taints: true, gates: resize + "=false"},
		{name: "old cluster", target: "auto", server: "v1.33.2", fail: "unsupported Kubernetes version"},
		{name: "invalid", target: "1.34bad", fail: "unsupported Kubernetes version"},
		{name: "version failure", target: "auto", fail: "discover Kubernetes version"},
		{name: "cannot discover", target: "1.34", server: "forbidden", fail: "discover resource.k8s.io/v1"},
		{name: "required API missing", target: "1.34", server: "incomplete", fail: "resourceslices"},
		{name: "explicit resize", target: "1.37", gates: resize + "=true", fail: resize},
		{name: "explicit taint rules", target: "1.34", gates: "DRADeviceTaintRules=true", fail: "DRADeviceTaintRules"},
		{name: "unsupported placement", target: "1.34", gates: placement, fail: "GenericWorkload"},
		{name: "workloads disabled by server", target: "1.38", gates: placement, fail: "podgroups"},
		{name: "missing group status", target: "1.38", server: "no-status", groups: true, gates: placement, fail: "podgroups/status"},
		{name: "missing composite group", target: "1.38", groups: true, gates: placement + ",CompositePodGroup=true", fail: "compositepodgroups"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				resources := metav1.APIResourceList{GroupVersion: strings.TrimPrefix(r.URL.Path, "/apis/")}
				var names []string
				switch r.URL.Path {
				case "/version":
					if tc.target != "auto" {
						t.Error("manual target requested /version")
					}
					if tc.server == "" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					fmt.Fprintf(w, `{"gitVersion":%q}`, tc.server)
					return
				case "/apis/resource.k8s.io/v1":
					if tc.server == "forbidden" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					names = []string{"resourceclaims", "deviceclasses"}
					if tc.server != "incomplete" {
						names = append(names, "resourceslices")
					}
					if tc.taints {
						names = append(names, "devicetaintrules")
					}
				case "/apis/scheduling.k8s.io/v1beta1":
					if tc.groups {
						names = []string{"podgroups"}
						if tc.server != "no-status" {
							names = append(names, "podgroups/status")
						}
					}
				default:
					t.Errorf("unexpected discovery %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				for _, name := range names {
					resources.APIResources = append(resources.APIResources, metav1.APIResource{Name: name})
				}
				if err := json.NewEncoder(w).Encode(resources); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			gates := utilfeature.DefaultMutableFeatureGate.DeepCopy()
			if tc.gates != "" {
				if err := gates.Set(tc.gates); err != nil {
					t.Fatal(err)
				}
			}
			client := discovery.NewDiscoveryClientForConfigOrDie(&rest.Config{Host: server.URL})
			empty, err := discoverCompatibility(t.Context(), client, tc.target, gates)
			if tc.fail != "" {
				if err == nil || !strings.Contains(err.Error(), tc.fail) {
					t.Fatalf("want error containing %q, got %v", tc.fail, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if empty == tc.taints || gates.Enabled(features.InPlacePodVerticalScalingSchedulerPreemption) != tc.wantResize {
				t.Fatalf("empty taint informer=%t, gates=%s", empty, gates)
			}
		})
	}
}

func TestEmptyDeviceTaintRulesOnly(t *testing.T) {
	real := fake.NewClientset(&resourcev1.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "slice"}})
	factory := informers.NewSharedInformerFactory(real, 0)
	registerEmptyDeviceTaintRules(factory)
	taints := factory.Resource().V1().DeviceTaintRules().Informer()
	slices := factory.Resource().V1().ResourceSlices().Informer()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), taints.HasSynced, slices.HasSynced) {
		t.Fatal("informer sync timed out")
	}
	if len(taints.GetStore().List()) != 0 || len(slices.GetStore().List()) != 1 {
		t.Fatal("expected empty taints and real slices")
	}
	for _, action := range real.Actions() {
		if action.GetResource().Resource == "devicetaintrules" {
			t.Fatalf("unexpected real %s", action.GetVerb())
		}
	}
}
