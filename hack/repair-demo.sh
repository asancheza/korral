#!/usr/bin/env bash
# Korral and GPUMend together: a GPU dies, GPUMend isolates the node and recreates
# the job, and Korral places it ahead of a job that has waited longer.
# Needs a cluster created with hack/kind.yaml, with the gpumend:dev image loaded.
#   GPUMEND=path/to/gpumend hack/repair-demo.sh [helm arguments]
# GPUs are declared on the nodes and the fault is a node condition written here,
# in the format of the GPUMend agent. The agent itself is not installed.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${GPUMEND:?set it to a checkout of github.com/asancheza/gpumend}"
k() { kubectl "$@"; }
start=$(date +%s)
say() { printf '%4ds  %s\n' $(($(date +%s) - start)) "$*"; }
fail() {
  echo "FAIL: $*" >&2
  k get nodes -L gpumend.io/health,topology.kubernetes.io/rack >&2
  k get pods,podgroups -o wide >&2
  k get events --sort-by=.lastTimestamp >&2 | tail -30
  k -n korral logs -l app.kubernetes.io/name=korral --tail=60 >&2
  k -n gpumend-system logs deploy/gpumend-operator --tail=60 >&2
  exit 1
}
eventually() { # DESCRIPTION COMMAND...
  local what=$1; shift
  for _ in $(seq 90); do "$@" && return; sleep 1; done
  fail "$what"
}

i=0
for n in $(k get nodes -l '!node-role.kubernetes.io/control-plane' -o name); do
  k label --overwrite "$n" "topology.kubernetes.io/rack=r0$((i / 2 + 1))" >/dev/null
  k patch "$n" --subresource=status --type=merge -p '{"status":{"capacity":{"nvidia.com/gpu":"8"},"allocatable":{"nvidia.com/gpu":"8"}}}' >/dev/null
  i=$((i + 1))
done

helm upgrade --install korral "${CHART:-charts/korral}" -n korral --create-namespace --wait --timeout 3m \
  --set pluginArgs.health.recoveredPriority=true "$@" >/dev/null
k apply -f "$GPUMEND/config/00-namespace.yaml" -f "$GPUMEND/config/admission.yaml" >/dev/null
sed -e 's/--dry-run=true/--dry-run=false/' -e 's/^\( *\)- --repair=manual/&\n\1- --probation=10s\n\1- --interval=2s/' \
  "$GPUMEND/config/operator.yaml" | k apply -f - >/dev/null
k -n gpumend-system rollout status deploy/gpumend-operator --timeout=2m >/dev/null

# job NAME PODS: each pod takes the 8 GPUs of a node.
job() {
  k apply -f - >/dev/null <<Y
apiVersion: scheduling.k8s.io/v1beta1
kind: PodGroup
metadata: {name: $1}
spec: {schedulingPolicy: {gang: {minCount: $2}}}
Y
  for p in $(seq "$2"); do
    k apply -f - >/dev/null <<Y
apiVersion: v1
kind: Pod
metadata: {name: $1-$p, labels: {job: $1}}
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
  done
}
is_running() { [ "$(k get pods -l "job=$1" --field-selector=status.phase=Running -o name | wc -l)" -eq "$2" ]; }
placed() { k get pods -l "job=$1" -o jsonpath='{.items[*].spec.nodeName}'; }
health() { [ "$(k get node "$1" -o jsonpath='{.metadata.labels.gpumend\.io/health}')" = "$2" ]; }
recovered() { [ -n "$(k get podgroup "$1" --ignore-not-found -o jsonpath='{.metadata.annotations.gpumend\.io/recovered-at}')" ]; }
fault() { # NODE STATUS MESSAGE
  k patch node "$1" --subresource=status --type=strategic -p "$(jq -nc --arg s "$2" --arg m "$3" --arg t "$(date -u +%FT%TZ)" \
    '{status: {conditions: [{type: "GPUMendFault", status: $s, reason: "RecentFaults", message: $m, lastTransitionTime: $t}]}}')" >/dev/null
}

job train 2; eventually "train does not run" is_running train 2
job other-a 1; eventually "other-a does not run" is_running other-a 1
job other-b 1; eventually "other-b does not run" is_running other-b 1
job queued 2; sleep 5
[ -z "$(placed queued)" ] || fail "queued was placed in a full cluster"
say "train runs on: $(placed train). The cluster is full, and another job of 2 nodes waits"

broken=$(k get pod train-1 -o jsonpath='{.spec.nodeName}')
old=$(k get pod train-2 -o jsonpath='{.metadata.uid}')
fault "$broken" True "$(jq -nc --arg t "$(date -u +%FT%TZ)" '[{id: "demo", t: $t, gpu: "0000:3b:00", kind: "xid", xid: 79}]')"
say "XID 79 on $broken: a GPU fell off the bus"
eventually "the node was not isolated" health "$broken" failed
say "GPUMend isolated $broken"
eventually "train was not recreated" recovered train
eventually "train has no new pods" bash -c '[ "$(kubectl get pod train-2 --ignore-not-found -o jsonpath="{.metadata.uid}")" != "'"$old"'" ] && [ "$(kubectl get pods -l job=train -o name | wc -l)" -eq 2 ]'
sleep 5
[ -z "$(placed train)" ] || fail "part of train was placed with one free node"
say "GPUMend recreated train. Only one node is free, so Korral places none of its pods"

k delete pod other-a-1 >/dev/null
eventually "train did not recover" is_running train 2
[ -z "$(placed queued)" ] || fail "queued went first"
case " $(placed train) " in *" $broken "*) fail "train is on the broken node" ;; esac
say "A node is freed. Korral runs train on: $(placed train). The older job still waits"

fault "$broken" False "[]"
k annotate node "$broken" "gpumend.io/repaired-at=$(date -u +%FT%TZ)" >/dev/null
say "Someone repairs $broken"
eventually "the node did not return" health "$broken" healthy
say "GPUMend returned $broken to service"
k delete pod other-b-1 >/dev/null
eventually "queued does not run" is_running queued 2
say "Korral runs the job that was waiting on: $(placed queued)"
