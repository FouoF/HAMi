#!/usr/bin/env bash
# Copyright 2026 The HAMi Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Linux CI, one isolated kind cluster per job. Requires Docker, Go, kind, kubectl,
# Helm, jq, OpenSSL and Python 3. Use the same locally built HAMi image in each job.
# Tested node tags: v1.35.8, v1.36.4, v1.37.0. Also run v1.37.0 with POD_GROUP_PLACEMENT=true.
# KEEP_CLUSTER=true preserves the kubeconfig and cluster for debugging.
# Example: SCHEDULER_TAG=pr-123 KIND_IMAGE=kindest/node:v1.35.8 hack/e2e-scheduler-framework.sh
set -euo pipefail
cd "$(dirname "$0")/.."
: "${SCHEDULER_TAG:?Set the tag of a local HAMi image containing scheduler-framework}"
: "${KIND_IMAGE:?Set the kind node image for this matrix job}"
image="projecthami/hami:$SCHEDULER_TAG"
docker image inspect "$image" >/dev/null
work=$(mktemp -d)
cluster="hami-fw-$(date +%s)-$$"
export KUBECONFIG="$work/kubeconfig"
cleanup() {
  if [[ ${KEEP_CLUSTER:-false} == true ]]; then
    echo "Keeping $cluster with KUBECONFIG=$KUBECONFIG"
  else
    kind delete cluster --name "$cluster"
    rm -r "$work"
  fi
}
trap cleanup EXIT
CGO_ENABLED=0 GOOS=linux go build -o "$work/plugin" ./test/e2e/framework/mock
# Use a separate job with POD_GROUP_PLACEMENT=true on Kubernetes 1.37+.
export POD_GROUP_PLACEMENT=${POD_GROUP_PLACEMENT:-false}
cat >"$work/kind.yaml" <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
EOF
case "$POD_GROUP_PLACEMENT" in
  true)
    cat >>"$work/kind.yaml" <<'EOF'
nodes:
  - role: control-plane
  - role: worker
  - role: worker
featureGates:
  GenericWorkload: true
  TopologyAwareWorkloadScheduling: true
runtimeConfig:
  scheduling.k8s.io/v1beta1: "true"
EOF
    ;;
  false) ;;
  *) echo "POD_GROUP_PLACEMENT must be true or false" >&2; exit 1 ;;
esac
kind create cluster --name "$cluster" --image "$KIND_IMAGE" --config "$work/kind.yaml" --wait 120s
kind load docker-image "$image" --name "$cluster"
version=$(kubectl get --raw /version | jq -er .gitVersion)
helm template hami charts/hami -n hami-system --kube-version "$version" \
  --set scheduler.mode=framework,scheduler.preemption.enabled=true,devicePlugin.enabled=false \
  --set scheduler.framework.podGroupPlacement="$POD_GROUP_PLACEMENT" \
  --set-string scheduler.extender.image.tag="$SCHEDULER_TAG" \
  --set scheduler.extender.image.pullPolicy=IfNotPresent,scheduler.gpuReservations.enabled=true \
  --set scheduler.patch.enabled=false,scheduler.admissionWebhook.failurePolicy=Fail >"$work/chart.yaml"
bash test/e2e/framework/run.sh "$cluster" "$work/chart.yaml" "$work/plugin"
