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
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/remotegpu"
)

func (p *Plugin) remoteUsage(r *request, trials tentative) *device.RemoteUsage {
	view := new(device.RemoteUsage)
	if p.preemption {
		for uid := range r.removed {
			view.Removed = append(view.Removed, string(uid))
		}
	}
	for uid, record := range trials {
		if !p.preemption || r.removed[uid] == nil {
			view.Added = append(view.Added, record.Info)
		}
	}
	return view
}

func (p *Plugin) startRemoteGPU(synced toolscache.InformerSynced) {
	remote, ok := device.GetDevices()[remotegpu.RemoteGPUCommonWord].(*remotegpu.RemoteGPUDevices)
	if !ok {
		return
	}
	remote.SetPodLister(p.pods, synced)
	go wait.UntilWithContext(p.ctx, func(ctx context.Context) {
		if !p.Ready() {
			return
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		remote.ReconcileServers(ctx)
		remote.ReconcileSessionStubs(ctx)
	}, 30*time.Second)
}
