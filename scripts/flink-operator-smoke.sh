#!/usr/bin/env bash
set -euo pipefail

work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
kubectl create namespace flink-staging
helm install sentinel-flink-operator \
  https://downloads.apache.org/flink/flink-kubernetes-operator-1.16.1/flink-kubernetes-operator-1.16.1-helm.tgz \
  --set webhook.create=false --wait --timeout 240s
docker exec sentinel-flink-ci-control-plane sh -c 'mkdir -p /tmp/sentinel-flink-state && chmod 0777 /tmp/sentinel-flink-state'
kubectl apply -f scripts/flink-operator-fixture.yaml
for attempt in $(seq 1 90); do
  state="$(kubectl -n flink-staging get flinkdeployment sentinel-job -o jsonpath='{.status.jobStatus.state}')"
  stable="$(kubectl -n flink-staging get flinkdeployment sentinel-job -o jsonpath='{.status.reconciliationStatus.lastStableSpec}')"
  if [[ "$state" == RUNNING && -n "$stable" ]]; then
    break
  fi
  sleep 2
done
[[ "$state" == RUNNING && -n "$stable" ]] || { kubectl -n flink-staging describe flinkdeployment sentinel-job; exit 1; }
export SENTINEL_STAGING_URL="$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
kubectl config view --raw --flatten --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' |
  base64 -d > "$work_dir/kube-ca.pem"
export SSL_CERT_FILE="$work_dir/kube-ca.pem"
token="$(kubectl -n flink-staging create token sentinel-restart --duration=10m)"
echo "::add-mask::$token"
export SENTINEL_STAGING_TOKEN="$token"
python -m scripts.flink_operator_smoke
docker exec sentinel-flink-ci-control-plane sh -c 'find /tmp/sentinel-flink-state/savepoints -name _metadata | grep -q .'
