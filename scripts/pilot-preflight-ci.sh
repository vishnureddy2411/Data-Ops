#!/usr/bin/env bash
set -euo pipefail

namespace=sentinel-pilot-ci
kubectl create namespace "$namespace"
kubectl --namespace="$namespace" apply -f deploy/examples/pilot-access.yaml

sandbox_config="$(mktemp)"
trap 'rm -f "$sandbox_config"' EXIT
kubectl config view --raw --minify --flatten > "$sandbox_config"
cluster="$(kubectl --kubeconfig="$sandbox_config" config view -o jsonpath='{.contexts[0].context.cluster}')"
token="$(kubectl --namespace="$namespace" create token sentinel-pilot-deployer --duration=10m)"
printf '::add-mask::%s\n' "$token"
kubectl --kubeconfig="$sandbox_config" config set-credentials pilot-test --token="$token" >/dev/null
kubectl --kubeconfig="$sandbox_config" config set-context pilot-test --cluster="$cluster" --user=pilot-test >/dev/null

export KUBECONFIG="$sandbox_config"
bash scripts/pilot-preflight.sh pilot-test "$namespace" deploy/k8s
kubectl --context=pilot-test --namespace="$namespace" apply --dry-run=server -k deploy/production -o name
kubectl --context=pilot-test --namespace="$namespace" apply --dry-run=server -k deploy/pilot -o json |
  jq -es 'map(if .kind == "List" then .items[] else . end) |
    map(select(.kind == "Deployment")) |
    any(.spec.template.spec.containers[0].env[];
        .name == "SENTINEL_MONITOR_ONLY" and .value == "1")'
if kubectl --context=pilot-test --namespace="$namespace" auth can-i get secrets --quiet; then
  printf 'The pilot identity has unexpected Secret access.\n' >&2
  exit 1
fi
if kubectl --context=pilot-test --namespace="$namespace" auth can-i delete deployments.apps --quiet; then
  printf 'The pilot identity has unexpected Deployment delete access.\n' >&2
  exit 1
fi
