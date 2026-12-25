#!/usr/bin/env bash
# KWOK cluster with Kubernetes 1.37.4 and no kube-scheduler. Everything lives in
# .kwok/.
set -euo pipefail
cd "$(dirname "$0")/.."
export KWOK_WORKDIR="$PWD/.kwok" KWOK_KUBE_VERSION=v1.37.4
NAME=gpu-scheduler
case "${1:-}" in
up)
  bin/kwokctl create cluster --name "$NAME" --runtime docker \
    --kubeconfig "$PWD/.kwok/kubeconfig" \
    --disable kube-scheduler --disable-qps-limits \
    --kube-feature-gates 'GenericWorkload=true,TopologyAwareWorkloadScheduling=true' \
    --kube-runtime-config 'scheduling.k8s.io/v1beta1=true' \
    --wait 3m
  ;;
down) bin/kwokctl delete cluster --name "$NAME" --kubeconfig "$PWD/.kwok/kubeconfig" ;;
*) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
