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

# Called only for a fresh kind cluster. Never install into another context.
set -euo pipefail
cluster=${1:?kind cluster name}
chart=${2:?rendered chart}
plugin=${3:?mock device plugin binary}
node="$cluster-control-plane"
[[ $(kubectl config current-context) == "kind-$cluster" ]]
workers=("$node")
if [[ ${POD_GROUP_PLACEMENT:-false} == true ]]; then
  workers=("$cluster-worker" "$cluster-worker2")
  [[ $(kubectl get nodes -o name | sort) == "$(printf 'node/%s\n' "$node" "${workers[@]}")" ]]
else
  [[ $(kubectl get nodes -o name) == "node/$node" ]]
fi
kubectl create namespace hami-system
diagnose() {
  kubectl get pods -A -o wide
  kubectl get events --sort-by=.metadata.creationTimestamp | tail -25
  kubectl -n hami-system logs deploy/hami-scheduler --tail=40
}
trap diagnose ERR
kubectl wait --for=condition=Ready nodes --all --timeout=90s
for index in "${!workers[@]}"; do
  node=${workers[$index]}
  docker cp "$plugin" "$node:/hami-mock"
  docker exec -d "$node" /hami-mock
  inventory=$(jq -cn --argjson offset "$((index * 2))" '[range(2) | {id:("GPU-mock-"+(.+$offset|tostring)),index:.,count:10,devmem:8192,devcore:100,type:"NVIDIA-NVIDIA GeForce RTX 3090",numa:0,mode:"hami-core",health:true}]')
  kubectl annotate node "$node" "hami.io/node-nvidia-register=$inventory"
  kubectl wait "node/$node" --for='jsonpath={.status.allocatable.nvidia\.com/gpu}=20' --timeout=60s
done
pause=$(docker exec "$node" crictl images -o json | jq -er '[.images[].repoTags[] | select(startswith("registry.k8s.io/pause:"))][0]')
# A short-lived test certificate avoids a separate certgen image in CI.
tls=$(mktemp -d)
trap 'rm -r "$tls"' EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=hami-webhook.hami-system.svc \
  -addext 'subjectAltName=DNS:hami-webhook.hami-system.svc,DNS:hami-scheduler.hami-system.svc' \
  -keyout "$tls/key" -out "$tls/cert" 2>"$tls/log"
kubectl -n hami-system create secret tls hami-scheduler-tls --cert="$tls/cert" --key="$tls/key"
ca=$(base64 <"$tls/cert" | tr -d '\n')
sed "s|^    clientConfig:$|    clientConfig:\\n      caBundle: $ca|" "$chart" | kubectl apply -f -
kubectl -n hami-system rollout status deploy/hami-scheduler --timeout=120s
python3 "$(dirname "$0")/cases.py" "$pause" "${workers[@]}"
