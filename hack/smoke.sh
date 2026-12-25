#!/usr/bin/env bash
# Installs the chart in the current cluster, created with hack/kind.yaml, and
# checks it with real pods. The GPUs are declared on the nodes, not real.
#   hack/smoke.sh [helm arguments, such as --set image.tag=dev]
set -euo pipefail
cd "$(dirname "$0")/.."
k() { kubectl "$@"; }
fail() { echo "FAIL: $*" >&2; k get pods -A -o wide >&2; k -n korral logs -l app.kubernetes.io/name=korral --tail=60 >&2; exit 1; }

# Two racks of two nodes. The kubelet refuses this label in --node-labels.
i=0
for n in $(k get nodes -l '!node-role.kubernetes.io/control-plane' -o name); do
  k label --overwrite "$n" "topology.kubernetes.io/rack=r0$((i / 2 + 1))" >/dev/null
  k patch "$n" --subresource=status --type=merge -p '{"status":{"capacity":{"nvidia.com/gpu":"8"},"allocatable":{"nvidia.com/gpu":"8"}}}' >/dev/null
  i=$((i + 1))
done

helm upgrade --install korral "${CHART:-charts/korral}" -n korral --create-namespace --wait --timeout 3m \
  --set pluginArgs.health.recoveredPriority=true \
  --set pluginArgs.compaction.maxMoves=1,pluginArgs.compaction.after=5s "$@" || fail "install"

# gang NAME PODS: each pod takes a whole node of 8 GPUs.
gang() {
  k apply -f - >/dev/null <<Y
apiVersion: scheduling.k8s.io/v1beta1
kind: PodGroup
metadata: {name: $1}
spec: {schedulingPolicy: {gang: {minCount: $2}}}
---
apiVersion: batch/v1
kind: Job
metadata: {name: $1}
spec:
  parallelism: $2
  completions: $2
  template:
    metadata: {labels: {gang: $1}}
    spec:
      schedulerName: korral
      schedulingGroup: {podGroupName: $1}
      restartPolicy: Never
      terminationGracePeriodSeconds: 0
      containers:
        - name: train
          image: registry.k8s.io/pause:3.10
          resources: {limits: {nvidia.com/gpu: 8}}
Y
}
running() {
  for _ in $(seq 60); do
    [ "$(k get pods -l "gang=$1" --field-selector=status.phase=Running -o name | wc -l)" -eq "$2" ] && return
    sleep 2
  done
  fail "$1 is not running"
}
leader() { k -n korral get lease korral -o jsonpath='{.spec.holderIdentity}' | cut -d_ -f1; }

gang fits 2
running fits 2
racks=$(for n in $(k get pods -l gang=fits -o jsonpath='{.items[*].spec.nodeName}'); do
  k get node "$n" -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/rack}{"\n"}'; done | sort -u | wc -l)
[ "$racks" -eq 1 ] || fail "the gang uses $racks racks"
echo "ok: a gang of 2 runs in one rack"

gang toobig 3
sleep 15
[ -z "$(k get pods -l gang=toobig -o jsonpath='{.items[*].spec.nodeName}')" ] || fail "part of a gang was placed"
echo "ok: a gang of 3 with 2 free nodes places no pod"

if k annotate podgroup fits gpumend.io/recovered-at=2026-01-01T00:00:00Z 2>/dev/null; then fail "the policy let the annotation in"; fi
echo "ok: the policy rejects the recovered annotation"

k create clusterrolebinding smoke-metrics --clusterrole=korral-korral-metrics-reader --serviceaccount=default:default --dry-run=client -o yaml | k apply -f - >/dev/null
old=$(leader)
k -n korral port-forward "pod/$old" 10259 >/dev/null &
trap 'kill %1 2>/dev/null || true' EXIT
sleep 3
[ "$(curl -sk -o /dev/null -w '%{http_code}' https://localhost:10259/metrics)" = 403 ] || fail "metrics are open"
metrics=$(curl -sfk -H "Authorization: Bearer $(k create token default)" https://localhost:10259/metrics) || fail "metrics"
grep -q '^korral_job_wait_seconds_count.* 1$' <<<"$metrics" || fail "no wait metric"
grep -q '^korral_waiting_jobs{.*reason="gpus".* 1$' <<<"$metrics" || fail "no waiting job: $(grep '^korral_waiting' <<<"$metrics")"
echo "ok: metrics need a token and report both jobs"

k -n korral delete pod "$old" >/dev/null
k delete job fits >/dev/null
running toobig 3
[ "$(leader)" != "$old" ] || fail "the lease did not move"
echo "ok: after deleting the leader, the other replica places the waiting gang"

k delete job toobig >/dev/null
k wait --for=delete pod -l gang=toobig --timeout=60s >/dev/null
# Two small pods on different nodes: three whole nodes are only free if one moves.
small() {
  k apply -f - >/dev/null <<Y
apiVersion: apps/v1
kind: Deployment
metadata: {name: $1}
spec:
  selector: {matchLabels: {gang: $1}}
  template:
    metadata:
      labels: {gang: $1}
      annotations: {korral.io/movable: "true"}
    spec:
      schedulerName: korral
      terminationGracePeriodSeconds: 0
      containers:
        - name: work
          image: registry.k8s.io/pause:3.10
          resources: {limits: {nvidia.com/gpu: 2}}
Y
  running "$1" 1
}
small one
node=$(k get pods -l gang=one -o jsonpath='{.items[0].spec.nodeName}')
k cordon "$node" >/dev/null
small two
k uncordon "$node" >/dev/null
gang scattered 3
running scattered 3
running one 1
running two 1
[ "$(k get pods -l 'gang in (one,two)' -o jsonpath='{.items[*].spec.nodeName}' | tr ' ' '\n' | sort -u | wc -l)" -eq 1 ] || fail "the small pods are still apart"
echo "ok: compaction moves a small pod and the gang of 3 runs"
