#!/usr/bin/env bash
# Prepara Kueue, Volcano, KAI y YuniKorn para el benchmark:
#   build    compila sus binarios en bin/ desde los tags oficiales
#   install  instala sus CRD en el clúster de hack/cluster.sh
# Los controladores corren en el host, como gpu-scheduler; los arranca bench.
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
  # Kueue lee el certificado de métricas de una ruta fija en /etc aunque las
  # métricas estén desactivadas. Es el único cambio sobre el tag.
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
  # El API server está en Docker y llega a los webhooks por host.docker.internal.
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
*) echo "uso: $0 build|install" >&2; exit 2 ;;
esac
