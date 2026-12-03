#!/usr/bin/env bash
set -euo pipefail

work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
kubectl create namespace staging
kubectl apply -f examples/rollback-rbac.yaml
previous="$(docker buildx imagetools inspect nginx:1.26-alpine --format '{{.Manifest.Digest}}')"
current="$(docker buildx imagetools inspect nginx:1.27-alpine --format '{{.Manifest.Digest}}')"
export SENTINEL_STAGING_PREVIOUS="nginx@${previous}"
export SENTINEL_STAGING_CURRENT="nginx@${current}"
kubectl -n staging create deployment payments --image="$SENTINEL_STAGING_PREVIOUS" --dry-run=client -o yaml |
  sed 's/name: nginx$/name: worker/' | kubectl apply -f -
kubectl -n staging rollout status deployment/payments --timeout=180s
kubectl -n staging set image deployment/payments worker="$SENTINEL_STAGING_CURRENT"
kubectl -n staging rollout status deployment/payments --timeout=180s
export SENTINEL_STAGING_URL="$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
kubectl config view --raw --flatten --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' |
  base64 -d > "$work_dir/kube-ca.pem"
export SSL_CERT_FILE="$work_dir/kube-ca.pem"
token="$(kubectl -n staging create token sentinel-rollback --duration=10m)"
echo "::add-mask::$token"
export SENTINEL_STAGING_TOKEN="$token"
export SENTINEL_STAGING_REVISION="$(kubectl -n staging get deployment payments -o jsonpath='{.metadata.annotations.deployment\.kubernetes\.io/revision}')"
python -m scripts.kubernetes_smoke
