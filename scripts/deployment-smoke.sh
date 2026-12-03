#!/usr/bin/env bash
set -euo pipefail

namespace=sentinel-ha
kubectl create namespace "$namespace"
secret="$(python -c 'import secrets; print(secrets.token_hex(24))')"
operator="$(python -c 'import secrets; print(secrets.token_hex(24))')"
viewer="$(python -c 'import secrets; print(secrets.token_hex(24))')"
other="$(python -c 'import secrets; print(secrets.token_hex(24))')"
for value in "$secret" "$operator" "$viewer" "$other"; do echo "::add-mask::$value"; done
kubectl -n "$namespace" create secret generic sentinel-db --from-literal=POSTGRES_PASSWORD="$secret"
accounts="$(printf '{"%s":{"tenant":"smoke","actor":"operator","role":"operator"},"%s":{"tenant":"smoke","actor":"viewer","role":"viewer"},"%s":{"tenant":"other","actor":"other","role":"viewer"}}' "$operator" "$viewer" "$other")"
kubectl -n "$namespace" create secret generic dataops-sentinel-runtime \
  --from-literal="SENTINEL_DATABASE_URL=postgresql://postgres:$secret@sentinel-db:5432/postgres" \
  --from-literal="SENTINEL_ACCOUNTS=$accounts"
kubectl -n "$namespace" apply -f scripts/deployment-smoke-db.yaml
kubectl -n "$namespace" rollout status deployment/sentinel-db --timeout=180s

docker build -t dataops-sentinel:0.3.0 .
kind load docker-image --name sentinel-ci dataops-sentinel:0.3.0
kubectl -n "$namespace" apply -k deploy/k8s
kubectl -n "$namespace" rollout status deployment/dataops-sentinel --timeout=180s
label=app.kubernetes.io/name=dataops-sentinel
mapfile -t initial < <(kubectl -n "$namespace" get pods -l "$label" -o name | sort)
test "${#initial[@]}" -eq 2

probe() {
  local pod="$1"
  shift
  kubectl -n "$namespace" exec -i "$pod" -- python - "$@" < scripts/deployment_probe.py
}

incident="$(probe "${initial[0]}" create)"
probe "${initial[1]}" read "$incident"
kubectl -n "$namespace" delete "${initial[0]}" --wait=true
probe "${initial[1]}" read "$incident"
kubectl -n "$namespace" rollout status deployment/dataops-sentinel --timeout=120s
mapfile -t replaced < <(kubectl -n "$namespace" get pods -l "$label" -o name | sort)
test "${#replaced[@]}" -eq 2
for pod in "${replaced[@]}"; do
  test "$pod" != "${initial[0]}"
  probe "$pod" read "$incident"
done

pg=(kubectl -n "$namespace" exec -i deployment/sentinel-db --)
"${pg[@]}" createdb -U postgres sentinel_restore
"${pg[@]}" pg_dump -U postgres -Fc postgres |
  "${pg[@]}" pg_restore -U postgres -d sentinel_restore --exit-on-error
rows="$("${pg[@]}" psql -XAt -U postgres -d sentinel_restore -v ON_ERROR_STOP=1 \
  -c "SELECT count(*) FROM audit JOIN incidents ON audit.tenant=incidents.tenant AND audit.incident=incidents.id WHERE incidents.pipeline='staging-failover'")"
test "$rows" -ge 2
echo "Verified two replicas, tenant boundaries, pod replacement, and PostgreSQL restore"
