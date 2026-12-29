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

package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/Project-HAMi/HAMi/pkg/device"
	versionmetrics "github.com/Project-HAMi/HAMi/pkg/metrics"
	schedulerpkg "github.com/Project-HAMi/HAMi/pkg/scheduler"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/config"
	clientpkg "github.com/Project-HAMi/HAMi/pkg/util/client"
)

type fakeMetricsProvider struct {
	nodeUsage      map[string]*schedulerpkg.NodeUsage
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

func (f *fakeMetricsProvider) InspectAllNodesUsage() *map[string]*schedulerpkg.NodeUsage {
	if f.isLeader != nil && !*f.isLeader {
		empty := make(map[string]*schedulerpkg.NodeUsage)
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

// TestStartMetricsServerBindFailure verifies that the metrics helper reports a
// bind error synchronously and never starts a serving goroutine.
func TestStartMetricsServerBindFailure(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	listener, err := startMetricsServer(t.Context(), &wg, occupied.Addr().String(), nil, false, errCh)
	if listener != nil {
		listener.Close()
		t.Fatal("metrics unexpectedly bound an occupied port")
	}
	var networkError *net.OpError
	if !errors.As(err, &networkError) || !strings.Contains(err.Error(), "metrics address") {
		t.Fatalf("expected synchronous metrics listener failure, got %v", err)
	}
	select {
	case err := <-errCh:
		t.Fatalf("no metrics server should have started, got async error %v", err)
	default:
	}
}

// TestStartMetricsServer verifies that the metrics endpoint remains available
// and that a serving failure reaches the scheduler's supervision channel.
func TestStartMetricsServer(t *testing.T) {
	provider := &fakeMetricsProvider{
		nodeUsage:    map[string]*schedulerpkg.NodeUsage{},
		quotaManager: device.NewQuotaManager(),
		podManager:   device.NewPodManager(),
	}
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	listener, err := startMetricsServer(t.Context(), &wg, "127.0.0.1:0", provider, false, errCh)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + listener.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errCh:
		if !errors.Is(err, net.ErrClosed) || !strings.Contains(err.Error(), "metrics server error") {
			t.Fatalf("expected supervised listener error, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("metrics server did not return its listener failure")
	}
}

// TestStartMetricsLifecycle exercises the real scheduler startup path with a
// fake Kubernetes client. It covers both metrics bind rollback and listener
// cleanup after a supervised server failure.
func TestStartMetricsLifecycle(t *testing.T) {
	previousInitGlobalClient := initGlobalClient
	previousInitDevices := initDevices
	previousListenTCP := listenTCP
	previousKubeClient := clientpkg.KubeClient
	previousScheduler := sher
	previousExtenderBind := config.ExtenderBind
	previousHTTPBind := config.HTTPBind
	previousMetricsBindAddress := config.MetricsBindAddress
	previousDevicePluginNamespace := config.DevicePluginNamespace
	previousDevicePluginServiceAccount := config.DevicePluginServiceAccount
	previousLeaderElect := config.LeaderElect
	previousHostName := config.HostName
	previousNodeAffinityScoreWeight := config.NodeAffinityScoreWeight
	previousEnableProfiling := enableProfiling
	previousTLSCertFile := tlsCertFile
	previousTLSKeyFile := tlsKeyFile
	t.Cleanup(func() {
		initGlobalClient = previousInitGlobalClient
		initDevices = previousInitDevices
		listenTCP = previousListenTCP
		clientpkg.KubeClient = previousKubeClient
		sher = previousScheduler
		config.ExtenderBind = previousExtenderBind
		config.HTTPBind = previousHTTPBind
		config.MetricsBindAddress = previousMetricsBindAddress
		config.DevicePluginNamespace = previousDevicePluginNamespace
		config.DevicePluginServiceAccount = previousDevicePluginServiceAccount
		config.LeaderElect = previousLeaderElect
		config.HostName = previousHostName
		config.NodeAffinityScoreWeight = previousNodeAffinityScoreWeight
		enableProfiling = previousEnableProfiling
		tlsCertFile = previousTLSCertFile
		tlsKeyFile = previousTLSKeyFile
	})

	initGlobalClient = func(...clientpkg.Option) {}
	initDevices = func() {}
	config.ExtenderBind = "127.0.0.1:0"
	config.HTTPBind = "127.0.0.1:0"
	config.DevicePluginNamespace = "test"
	config.DevicePluginServiceAccount = "test"
	config.LeaderElect = false
	config.NodeAffinityScoreWeight = 0
	enableProfiling = false
	tlsCertFile = ""
	tlsKeyFile = ""

	t.Run("metrics bind failure releases earlier listeners", func(t *testing.T) {
		clientpkg.KubeClient = k8sfake.NewSimpleClientset()
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer occupied.Close()
		config.MetricsBindAddress = occupied.Addr().String()

		var acquired []net.Listener
		t.Cleanup(func() {
			for _, listener := range acquired {
				listener.Close()
			}
		})
		listenTCP = func(network, address string) (net.Listener, error) {
			listener, err := net.Listen(network, address)
			if err == nil {
				acquired = append(acquired, listener)
			}
			return listener, err
		}

		err = start(t.Context())
		var networkError *net.OpError
		if !errors.As(err, &networkError) || !strings.Contains(err.Error(), "metrics address") {
			t.Fatalf("expected startup to return the metrics bind error, got %v", err)
		}
		if len(acquired) != 2 {
			t.Fatalf("startup acquired %d listeners before metrics failed, want 2", len(acquired))
		}
		for _, listener := range acquired {
			rebound, bindErr := net.Listen("tcp", listener.Addr().String())
			if bindErr != nil {
				t.Errorf("listener %s was not released: %v", listener.Addr(), bindErr)
				continue
			}
			rebound.Close()
		}
	})

	t.Run("supervised server failure releases all listeners", func(t *testing.T) {
		clientpkg.KubeClient = k8sfake.NewSimpleClientset()
		config.MetricsBindAddress = "127.0.0.1:0"
		var (
			listenersMu sync.Mutex
			listeners   []net.Listener
			stopping    bool
		)
		acquired := make(chan net.Listener, 3)
		listenTCP = func(network, address string) (net.Listener, error) {
			listener, err := net.Listen(network, address)
			if err == nil {
				listenersMu.Lock()
				listeners = append(listeners, listener)
				closeImmediately := stopping
				listenersMu.Unlock()
				if closeImmediately {
					listener.Close()
				}
				acquired <- listener
			}
			return listener, err
		}

		result := make(chan error, 1)
		done := make(chan struct{})
		t.Cleanup(func() {
			listenersMu.Lock()
			stopping = true
			acquiredListeners := append([]net.Listener(nil), listeners...)
			listenersMu.Unlock()
			for _, listener := range acquiredListeners {
				listener.Close()
			}
			<-done
		})
		go func() {
			result <- start(t.Context())
			close(done)
		}()

		startedListeners := make([]net.Listener, 0, cap(acquired))
		for len(startedListeners) < cap(acquired) {
			select {
			case listener := <-acquired:
				startedListeners = append(startedListeners, listener)
			case <-time.After(5 * time.Second):
				t.Fatalf("startup acquired %d listeners, want 3", len(startedListeners))
			}
		}
		if err := startedListeners[0].Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-result:
			if !errors.Is(err, net.ErrClosed) || !strings.Contains(err.Error(), "extender server error") {
				t.Fatalf("expected supervised extender error, got %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("startup did not return the supervised server error")
		}
		for _, listener := range startedListeners {
			rebound, err := net.Listen("tcp", listener.Addr().String())
			if err != nil {
				t.Errorf("listener %s was not released: %v", listener.Addr(), err)
				continue
			}
			rebound.Close()
		}
	})

	t.Run("termination signal releases all listeners", func(t *testing.T) {
		clientpkg.KubeClient = k8sfake.NewSimpleClientset()
		config.MetricsBindAddress = "127.0.0.1:0"
		acquired := make(chan net.Listener, 3)
		listenTCP = func(network, address string) (net.Listener, error) {
			listener, err := net.Listen(network, address)
			if err == nil {
				acquired <- listener
			}
			return listener, err
		}

		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		done := make(chan struct{})
		t.Cleanup(func() {
			cancel()
			<-done
		})
		go func() {
			result <- start(ctx)
			close(done)
		}()

		startedListeners := make([]net.Listener, 0, cap(acquired))
		for len(startedListeners) < cap(acquired) {
			select {
			case listener := <-acquired:
				startedListeners = append(startedListeners, listener)
			case <-time.After(5 * time.Second):
				t.Fatalf("startup acquired %d listeners, want 3", len(startedListeners))
			}
		}
		cancel()
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("expected a clean shutdown, got %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("startup did not return after its context was canceled")
		}
		for _, listener := range startedListeners {
			rebound, err := net.Listen("tcp", listener.Addr().String())
			if err != nil {
				t.Errorf("listener %s was not released: %v", listener.Addr(), err)
				continue
			}
			rebound.Close()
		}
	})

	t.Run("tracing endpoint", func(t *testing.T) {
		tests := []struct {
			name       string
			endpoint   string
			wantTracer bool
		}{
			{name: "valid endpoint turns tracing on", endpoint: "http://127.0.0.1:4317", wantTracer: true},
			// A tracing typo must not stop the scheduler from placing pods.
			{name: "invalid endpoint keeps the scheduler running", endpoint: "otel-collector:4317"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", tt.endpoint)
				t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
				t.Setenv("OTEL_SDK_DISABLED", "")
				global := otel.GetTracerProvider()
				t.Cleanup(func() {
					if otel.GetTracerProvider() != global {
						otel.SetTracerProvider(global)
					}
				})
				clientpkg.KubeClient = k8sfake.NewSimpleClientset()
				config.MetricsBindAddress = "127.0.0.1:0"
				acquired := make(chan net.Listener, 3)
				listenTCP = func(network, address string) (net.Listener, error) {
					listener, err := net.Listen(network, address)
					if err == nil {
						acquired <- listener
					}
					return listener, err
				}

				ctx, cancel := context.WithCancel(t.Context())
				result := make(chan error, 1)
				done := make(chan struct{})
				t.Cleanup(func() {
					cancel()
					<-done
				})
				go func() {
					result <- start(ctx)
					close(done)
				}()

				for started := range cap(acquired) {
					select {
					case <-acquired:
					case <-time.After(5 * time.Second):
						t.Fatalf("startup acquired %d listeners, want 3", started)
					}
				}
				cancel()
				select {
				case err := <-result:
					if err != nil {
						t.Fatalf("expected a clean shutdown, got %v", err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("startup did not return after its context was canceled")
				}
				if got := otel.GetTracerProvider() != global; got != tt.wantTracer {
					t.Fatalf("tracing on = %v, want %v", got, tt.wantTracer)
				}
			})
		}
	})

	t.Run("termination signal while caches sync stops startup", func(t *testing.T) {
		var recovered atomic.Bool
		client := k8sfake.NewSimpleClientset()
		// Fail every list like an unreachable API server, so the informer
		// caches never sync and Start keeps waiting on them.
		client.PrependReactor("list", "*", func(ktesting.Action) (bool, runtime.Object, error) {
			if !recovered.Load() {
				return true, nil, errors.New("API unavailable")
			}
			return false, nil, nil
		})
		clientpkg.KubeClient = client
		config.MetricsBindAddress = "127.0.0.1:0"
		var acquired []net.Listener
		t.Cleanup(func() {
			for _, listener := range acquired {
				listener.Close()
			}
		})
		listenTCP = func(network, address string) (net.Listener, error) {
			listener, err := net.Listen(network, address)
			if err == nil {
				acquired = append(acquired, listener)
			}
			return listener, err
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		result := make(chan error, 1)
		done := make(chan struct{})
		t.Cleanup(func() {
			// Let the caches sync, so a startup that ignored the cancellation
			// still returns before the parent test restores shared state.
			recovered.Store(true)
			<-done
		})
		go func() {
			result <- start(ctx)
			close(done)
		}()
		select {
		case err := <-result:
			if err != nil {
				t.Fatalf("expected a clean shutdown, got %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("startup kept waiting for the informer caches after its context was canceled")
		}
		if len(acquired) != 0 {
			t.Fatalf("startup acquired %d listeners after its context was canceled, want 0", len(acquired))
		}
	})
}
