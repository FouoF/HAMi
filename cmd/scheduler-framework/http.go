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
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/admission"
	"github.com/Project-HAMi/HAMi/pkg/scheduler/framework/plugins/devicescheduling"
)

type endpoints struct {
	address, cert, key, metrics string
	placement, legacy           bool
}

func (o endpoints) start(ctx context.Context, p *devicescheduling.Plugin) error {
	if o.metrics != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(p.Registry(o.legacy), promhttp.HandlerOpts{}))
		if err := serve(ctx, o.metrics, &http.Server{Handler: mux, ReadHeaderTimeout: 15 * time.Second}); err != nil {
			return err
		}
	}
	if o.address == "" {
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /refit", func(w http.ResponseWriter, r *http.Request) {
		var req device.NumaRefitRequest
		var response device.NumaRefitResponse
		fields := strings.Fields(r.Header.Get("Authorization"))
		if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
			response.FailureReason = "missing bearer token"
		} else if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			response.FailureReason = err.Error()
		} else {
			response = p.Refit(r.Context(), req, fields[1])
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(response); err != nil {
			klog.ErrorS(err, "Write NUMA refit response")
		}
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !p.Ready() {
			http.Error(w, "waiting for active scheduler", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 15 * time.Second, ReadTimeout: time.Minute, WriteTimeout: time.Minute}
	if o.cert != "" || o.key != "" {
		watcher, err := certwatcher.New(o.cert, o.key)
		if err != nil {
			return fmt.Errorf("load webhook certificate: %w", err)
		}
		quota, err := p.StartAdmissionQuota()
		if err != nil {
			return fmt.Errorf("start webhook quota informers: %w", err)
		}
		wh, err := admission.NewWithQuota(func(pod *corev1.Pod) error { return devicescheduling.ValidatePlacement(pod, o.placement) }, quota)
		if err != nil {
			return err
		}
		mux.HandleFunc("/webhook-readyz", func(w http.ResponseWriter, r *http.Request) {
			if quota() == nil {
				http.Error(w, "waiting for admission quota", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
			if quota() == nil {
				http.Error(w, "webhook not ready", http.StatusServiceUnavailable)
				return
			}
			wh.ServeHTTP(w, r)
		})
		server.TLSConfig = &tls.Config{GetCertificate: watcher.GetCertificate, MinVersion: tls.VersionTLS12}
		go func() {
			if err := watcher.Start(ctx); err != nil && ctx.Err() == nil {
				klog.Fatalf("watch webhook certificate: %v", err)
			}
		}()
	}
	return serve(ctx, o.address, server)
}
func serve(ctx context.Context, address string, server *http.Server) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	if server.TLSConfig != nil {
		listener = tls.NewListener(listener, server.TLSConfig)
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			klog.Fatalf("HAMi HTTP server: %v", err)
		}
	}()
	go func() {
		<-ctx.Done()
		drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			klog.ErrorS(err, "Cannot drain HAMi HTTP server")
		}
	}()
	return nil
}
