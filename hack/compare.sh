#!/usr/bin/env bash
# Prepares Kueue, Volcano, KAI, and YuniKorn for the benchmark:
#   build    builds their binaries into bin/ from the official tags
#   install  installs their CRDs in the cluster of hack/cluster.sh
# The controllers run on the host, like gpu-scheduler; bench starts them.
set -euo pipefail
cd "$(dirname "$0")/.."
KUEUE=v0.21.2 VOLCANO=v1.16.1 KAI=v0.22.0 YUNIKORN=v1.10.0
W=.kwok/compare
mkdir -p "$W" .kwok/certs bin

clone() {
  [[ -d "$W/$1" ]] || git -c advice.detachedHead=false clone -q --depth 1 --branch "$3" "https://github.com/$2" "$W/$1"
}

case "${1:-}" in
build)
  clone kueue kubernetes-sigs/kueue "$KUEUE"
  clone volcano volcano-sh/volcano "$VOLCANO"
  B="$PWD/bin"
  # Kueue reads the metrics certificate from a fixed path in /etc even when
  # metrics are off. This is the only change over the tag.
  sed -i.orig 's|^const defaultMetricsCertPath = .*|var defaultMetricsCertPath = os.Getenv("KUEUE_CERTS")|' "$W/kueue/cmd/kueue/app/server.go"
  (cd "$W/kueue" && go build -o "$B/kueue" ./cmd/kueue)
  (cd "$W/volcano" && go build -o "$B/vc-scheduler" ./cmd/scheduler && go build -o "$B/vc-controller-manager" ./cmd/controller-manager)
  clone kai kai-scheduler/KAI-scheduler "$KAI"
  clone yunikorn apache/yunikorn-k8shim "$YUNIKORN"
  for c in scheduler binder podgroupcontroller queuecontroller; do
    (cd "$W/kai" && CGO_ENABLED=0 go build -o "$B/kai-$c" "./cmd/$c")
  done
  (cd "$W/yunikorn" && CGO_ENABLED=0 go build -o "$B/yunikorn" ./pkg/cmd/shim)
  ;;
install)
  export KUBECONFIG="$PWD/.kwok/kubeconfig"
  clone volcano volcano-sh/volcano "$VOLCANO"
  clone kai kai-scheduler/KAI-scheduler "$KAI"
  [[ -f "$W/kueue.yaml" ]] || curl -fsSL -o "$W/kueue.yaml" "https://github.com/kubernetes-sigs/kueue/releases/download/$KUEUE/manifests.yaml"
  # The API server runs in Docker and reaches the webhooks through
  # host.docker.internal.
  C=.kwok/certs
  if [[ ! -f $C/ca.crt ]]; then
    openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj /CN=gpu-scheduler-bench \
      -addext subjectAltName=DNS:host.docker.internal -addext basicConstraints=critical,CA:TRUE \
      -keyout $C/tls.key -out $C/tls.crt 2>/dev/null
    cp $C/tls.crt $C/ca.crt
  fi
  CA=$(base64 <$C/ca.crt | tr -d '\n') perl -0pe \
    's{^( +)service:\n +name: kueue-webhook-service\n +namespace: kueue-system\n +path: (\S+)\n}{$1url: https://host.docker.internal:19443$2\n$1caBundle: $ENV{CA}\n}mg' \
    "$W/kueue.yaml" >"$W/kueue-patched.yaml"
  perl -ne 'BEGIN{$/="\n---\n"} print if /^kind: CustomResourceDefinition/m' "$W/kueue-patched.yaml" >"$W/kueue-crds.yaml"
  perl -ne 'BEGIN{$/="\n---\n"} print if /^kind: (Mutating|Validating)WebhookConfiguration/m' "$W/kueue-patched.yaml" >"$W/kueue-webhooks.yaml"
  kubectl create namespace kueue-system --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  kubectl apply --server-side -f "$W/kueue-crds.yaml" -f "$W/volcano/installer/helm/chart/volcano/crd/bases" -f "$W/volcano/installer/helm/chart/volcano/charts/jobflow/crd/bases" >/dev/null
  find "$W/kai/deployments/kai-scheduler/crds" -name '*.yaml' -exec kubectl apply --server-side -f {} ';' >/dev/null
  kubectl wait --for=condition=Established crd --all --timeout=60s >/dev/null
  ;;
*) echo "usage: $0 build|install" >&2; exit 2 ;;
esac
