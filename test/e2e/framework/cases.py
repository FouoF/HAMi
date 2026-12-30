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

"""Exercise the real scheduler against a fresh kind cluster with two simulated GPUs per node."""

import json
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

PAUSE, NODE, *EXTRA = sys.argv[1:]
CARDS = {"GPU-mock-0", "GPU-mock-1"}
ALLOC = "hami.io/vgpu-devices-allocated"
LOCK = "hami.io/mutex.lock"
UIDS = {}


def kubectl(*args, obj=None):
    return subprocess.check_output(
        ["kubectl", "--request-timeout=12s", *args],
        input=json.dumps(obj) if obj else None,
        text=True,
    ).strip()


def get(*args):
    return json.loads(kubectl("get", *args, "-o", "json"))


def check(value, message):
    if not value:
        raise AssertionError(message)


def wait(description, condition, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = condition()
        if result:
            return result
        time.sleep(0.5)
    raise TimeoutError(description)


def create(kind, name, spec, api="v1", **metadata):
    obj = {
        "apiVersion": api,
        "kind": kind,
        "metadata": {"name": name, **metadata},
        "spec": spec,
    }
    return json.loads(kubectl("create", "-f", "-", "-o", "json", obj=obj))


def patch(kind, name, spec):
    kubectl("patch", kind, name, "--type=merge", "-p", json.dumps({"spec": spec}))


def delete(kind, *names):
    kubectl("delete", kind, *names, "--timeout=45s")


def pod(
    name,
    memory=8192,
    count=1,
    policy="spread",
    high=False,
    gated=False,
    delay=0,
    group=None,
    node_policy=None,
    **constraints,
):
    container = {
        "name": "gpu",
        "image": PAUSE,
        "imagePullPolicy": "Never",
        "resources": {"limits": {"nvidia.com/gpu": count, "nvidia.com/gpumem": memory}},
    }
    spec = {
        "containers": [container],
        "terminationGracePeriodSeconds": delay + 2,
        **constraints,
    }
    if delay:
        container["lifecycle"] = {"preStop": {"sleep": {"seconds": delay}}}
    if high:
        spec["priorityClassName"] = "gpu-high"
    if gated:
        spec["schedulingGates"] = [{"name": "hami.io/e2e"}]
    annotations = {"hami.io/gpu-scheduler-policy": policy}
    if node_policy:
        annotations["hami.io/node-scheduler-policy"] = node_policy
    if group:
        spec["schedulingGroup"] = {"podGroupName": group}
        annotations.update(
            {
                "hami.io/node-scheduler-policy": "superpod",
                "hami.io/topology-gang-size": "2",
            }
        )
    p = create("Pod", name, spec, labels={"case": name}, annotations=annotations)
    check(p["spec"]["schedulerName"] == "hami-scheduler", f"webhook missed {name}")
    UIDS[name] = p["metadata"]["uid"]


def event(name, reason, text=""):
    events = get("events", "--field-selector", "involvedObject.uid=" + UIDS[name])
    return any(
        e["reason"] == reason and text.lower() in e["message"].lower()
        for e in events["items"]
    )


def blocked(name, reason):
    wait(
        f"{name} missing FailedScheduling {reason}",
        lambda: event(name, "FailedScheduling", reason),
    )
    p = get("pod", name)
    check(
        not p["spec"].get("nodeName") and not p["metadata"]["annotations"].get(ALLOC),
        name,
    )


def running(name, memory=8192, count=1, node=NODE):
    kubectl("wait", "--for=condition=Ready", "pod/" + name, "--timeout=55s")
    p = get("pod", name)
    annotations = p["metadata"]["annotations"]
    check(
        p["spec"]["nodeName"] == node
        and annotations["hami.io/bind-phase"] == "allocating",
        name,
    )
    entries = re.findall(r"(GPU-[^,;:]+),NVIDIA,([0-9]+),", annotations[ALLOC])
    cards = {gpu for gpu, _ in entries}
    expected = CARDS if node == NODE else {"GPU-mock-2", "GPU-mock-3"}
    check(len(entries) == len(cards) == count and cards <= expected, entries)
    check(all(int(size) == memory for _, size in entries), entries)
    # Emulate the Device Plugin acknowledgement only after kubelet started the container.
    kubectl(
        "annotate",
        "pod",
        name,
        "hami.io/bind-phase=success",
        "hami.io/vgpu-devices-to-allocate=",
        "--overwrite",
    )
    kubectl("annotate", "node", node, LOCK + "-")
    return cards


def compatibility():
    version = json.loads(kubectl("get", "--raw", "/version"))["gitVersion"]
    minor = int(version.split(".")[1])
    resources = json.loads(kubectl("get", "--raw", "/apis/resource.k8s.io/v1"))[
        "resources"
    ]
    missing = not any(r["name"] == "devicetaintrules" for r in resources)
    logs = kubectl("-n", "hami-system", "logs", "deploy/hami-scheduler")
    expected = [
        f'kubernetesVersion="{version}"',
        f"emptyDeviceTaintRuleInformer={str(missing).lower()}",
        f"resizePreemption={str(minor >= 38).lower()}",
    ]
    check(
        any(all(field in line for field in expected) for line in logs.splitlines()),
        expected,
    )
    image = get("pods", "-n", "hami-system")["items"][0]["status"]["containerStatuses"][
        0
    ]["imageID"]
    print(version, image, "emptyTaints", missing, flush=True)


def node_scoring():
    (second,) = EXTRA
    pod("load", 4096, nodeSelector={"kubernetes.io/hostname": NODE})
    running("load", 4096)
    pod("near", 2048, node_policy="binpack")
    running("near", 2048, node=NODE)
    pod("far", 2048, node_policy="spread")
    running("far", 2048, node=second)
    delete("pod", "load", "near", "far")
    # Constrain the capacity, preemption and rollback tests to one node.
    kubectl("cordon", second)


def placement():
    pod("excluded", nodeSelector={"hami.io/no-such-node": "true"})
    blocked("excluded", "affinity")
    delete("pod", "excluded")
    pod("first", 2048)
    first = running("first", 2048)
    pod("packed", 2048, policy="binpack")
    check(running("packed", 2048) == first, "binpack selected another card")
    pod("spread", 2048)
    check(running("spread", 2048) == CARDS - first, "spread reused the busy card")
    delete("pod", "first", "packed", "spread")


def capacity():
    pod("full", count=2)
    running("full", count=2)
    kubectl("-n", "hami-system", "rollout", "restart", "deploy/hami-scheduler")
    kubectl(
        "-n",
        "hami-system",
        "rollout",
        "status",
        "deploy/hami-scheduler",
        "--timeout=100s",
    )
    pod("waiting", 4096)
    blocked("waiting", "CardInsufficientMemory")
    delete("pod", "full")
    running("waiting", 4096)
    delete("pod", "waiting")


def contention():
    # Each request fits alone. Together they would exceed both GPUs' memory.
    names = ("left", "right")
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda name: pod(name, 6144, count=2), names))

    def bound():
        pods = get("pods", "-l", "case in (left,right)")["items"]
        scheduled = [p["metadata"]["name"] for p in pods if p["spec"].get("nodeName")]
        check(len(scheduled) <= 1, f"oversubscribed GPUs: {scheduled}")
        return scheduled

    (winner,) = wait("first concurrent bind", bound)
    loser = next(name for name in names if name != winner)
    running(winner, 6144, count=2)
    blocked(loser, "CardInsufficientMemory")
    delete("pod", winner)
    running(loser, 6144, count=2)
    delete("pod", loser)


def preemption():
    kubectl("create", "priorityclass", "gpu-high", "--value=10000")
    pod("victim", delay=15)
    running("victim")
    pod("impossible", 16384, high=True)
    blocked("impossible", "CardInsufficientMemory")
    check(
        not get("pod", "victim")["metadata"].get("deletionTimestamp"),
        "unnecessary eviction",
    )
    delete("pod", "impossible")
    pod("winner", count=2, high=True)
    wait(
        "nomination",
        lambda: get("pod", "winner")["status"].get("nominatedNodeName") == NODE,
    )
    wait("preempted event", lambda: event("victim", "Preempted"))
    pod("later")
    blocked("later", "nominated")
    running("winner", count=2)
    # A second preemption can delete the contender before PreBind finishes.
    # Keep the original UID in the failure so the event can be traced in CI.
    later = get("pods", "--field-selector", "metadata.name=later")["items"]
    check(
        later
        and later[0]["metadata"]["uid"] == UIDS["later"]
        and not later[0]["metadata"].get("deletionTimestamp")
        and not later[0]["spec"].get("nodeName"),
        f"nomination bypassed: victim={UIDS['victim']} winner={UIDS['winner']} later={UIDS['later']}",
    )
    delete("pod", "winner")
    running("later")
    delete("pod", "later")


def reservation():
    spec = {
        "nodeName": NODE,
        "ttlSeconds": 180,
        "podSelector": {"matchLabels": {"case": "owner"}},
        "devices": [{"uuid": "GPU-mock-0", "memoryMiB": 8192}],
    }
    create("GPUReservation", "hold", spec, "hami.io/v1alpha1")

    def phase():
        return get("gpureservation", "hold").get("status", {}).get("phase")

    wait("reservation held", lambda: phase() == "Held")
    pod("other")
    check(running("other") == {"GPU-mock-1"}, "reserved card taken")
    pod("owner")
    check(running("owner") == {"GPU-mock-0"}, "owner missed reservation")
    wait("reservation released", lambda: phase() == "Released")
    delete("pod", "owner", "other")
    delete("gpureservation", "hold")
    spec["devices"].append({"uuid": "GPU-mock-1", "memoryMiB": 8192})
    create("GPUReservation", "hold", spec, "hami.io/v1alpha1")
    wait("both cards held", lambda: phase() == "Held")
    pod("released", count=2)
    blocked("released", "CardInsufficientMemory")
    delete("gpureservation", "hold")
    running("released", count=2)
    delete("pod", "released")


def quota():
    pod("gated", gated=True)
    key = "limits.nvidia.com/gpumem"
    create("ResourceQuota", "memory", {"hard": {key: "4096"}})
    wait(
        "quota controller",
        lambda: (
            get("resourcequota", "memory").get("status", {}).get("hard", {}).get(key)
        ),
    )
    patch("pod", "gated", {"schedulingGates": []})
    blocked("gated", "quota")
    patch("resourcequota", "memory", {"hard": {key: "8192"}})
    running("gated")
    delete("pod", "gated")
    delete("resourcequota", "memory")


def rollback():
    api = "admissionregistration.k8s.io/v1"
    name = "reject-e2e-bind"
    message = "intentional HAMi E2E bind rejection"
    policy = {
        "failurePolicy": "Fail",
        "matchConstraints": {
            "resourceRules": [
                {
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "operations": ["CREATE"],
                    "resources": ["pods/binding"],
                }
            ]
        },
        "matchConditions": [
            {
                "name": "probe",
                "expression": "request.namespace == 'default' && request.name in ['denied', 'bind-probe']",
            }
        ],
        "validations": [{"expression": "false", "message": message}],
    }
    create("ValidatingAdmissionPolicy", name, policy, api)
    create(
        "ValidatingAdmissionPolicyBinding",
        name,
        {"policyName": name, "validationActions": ["Deny"]},
        api,
    )
    try:
        # No scheduler handles the probe. A scheduling gate would itself reject Bind.
        create(
            "Pod",
            "bind-probe",
            {
                "schedulerName": "unused-e2e-probe",
                "containers": [
                    {"name": "pause", "image": PAUSE, "imagePullPolicy": "Never"}
                ],
            },
        )

        def policy_ready():
            # Check admission before allowing the scheduler to send a real Bind.
            probe = subprocess.run(
                [
                    "kubectl",
                    "--request-timeout=10s",
                    "create",
                    "--raw",
                    "/api/v1/namespaces/default/pods/bind-probe/binding?dryRun=All",
                    "-f",
                    "-",
                ],
                input=json.dumps(
                    {
                        "apiVersion": "v1",
                        "kind": "Binding",
                        "metadata": {"name": "bind-probe", "namespace": "default"},
                        "target": {"kind": "Node", "name": NODE},
                    }
                ),
                capture_output=True,
                check=False,
                text=True,
            )
            if probe.returncode == 0:
                return False
            check(message in probe.stderr, probe.stderr)
            return True

        wait("bind policy ready", policy_ready)
        delete("pod", "bind-probe")
        pod("denied", count=2)
        wait("bind rejection", lambda: event("denied", "FailedScheduling", message))
        wait("Unreserve", lambda: event("denied", "DeviceRollback"))

        def clean():
            p = get("pod", "denied")
            keys = {
                ALLOC,
                "hami.io/vgpu-devices-to-allocate",
                "hami.io/vgpu-node",
                "hami.io/bind-phase",
            }
            return (
                not p["spec"].get("nodeName")
                and not keys.intersection(p["metadata"]["annotations"])
                and not get("node", NODE)["metadata"]["annotations"].get(LOCK)
            )

        wait("allocation and lock cleanup", clean)
        delete("pod", "denied")
        pod("recovered", count=2)
        running("recovered", count=2)
        delete("pod", "recovered")
    finally:
        delete("validatingadmissionpolicybinding", name)
        delete("validatingadmissionpolicy", name)


def cross_node_gang():
    (second,) = EXTRA
    kubectl("label", "node", second, "hami.io/superpodid=a")
    kubectl("uncordon", second)
    create(
        "PodGroup",
        "pair",
        {"schedulingPolicy": {"gang": {"minCount": 2}}},
        "scheduling.k8s.io/v1beta1",
    )
    for name, node in [("pair-a", NODE), ("pair-b", second)]:
        pod(name, count=2, group="pair", nodeSelector={"kubernetes.io/hostname": node})
    running("pair-a", count=2, node=NODE)
    running("pair-b", count=2, node=second)
    delete("pod", "pair-a", "pair-b")
    delete("podgroup", "pair")


def gang():
    kubectl("label", "node", NODE, "hami.io/superpodid=a")
    pod("background")
    running("background")
    create(
        "PodGroup",
        "team",
        {
            "schedulingPolicy": {"gang": {"minCount": 2}},
            "priorityClassName": "gpu-high",
        },
        "scheduling.k8s.io/v1beta1",
    )
    pod("member-a", high=True, group="team")
    check(not get("pod", "member-a")["spec"].get("nodeName"), "partial bind")
    pod("member-b", high=True, group="team")
    wait("gang preemption", lambda: event("background", "Preempted"))
    # Either member can acquire the device lock first.
    pending = {"member-a", "member-b"}
    cards = set()
    while pending:
        name = wait(
            "gang member startup",
            lambda: next(
                (n for n in pending if get("pod", n)["status"]["phase"] == "Running"),
                None,
            ),
        )
        cards.update(running(name))
        pending.remove(name)
    check(cards == CARDS, "gang members share a full card")
    delete("pod", "member-a", "member-b")
    delete("podgroup", "team")


cases = [
    compatibility,
    placement,
    capacity,
    contention,
    preemption,
    reservation,
    quota,
    rollback,
]
if os.environ.get("POD_GROUP_PLACEMENT") == "true":
    cases.insert(1, node_scoring)
    cases.extend([gang, cross_node_gang])

for case in cases:
    print("RUN", case.__name__, flush=True)
    case()
    print("PASS", case.__name__, flush=True)
