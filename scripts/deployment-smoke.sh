#!/usr/bin/env bash
set -euo pipefail

namespace=sentinel-ha
kubectl create namespace "$namespace"
secret="$(python -c 'import secrets; print(secrets.token_hex(24))')"
operator="$(python -c 'import secrets; print(secrets.token_hex(24))')"
viewer="$(python -c 'import secrets; print(secrets.token_hex(24))')"
other="$(python -c 'import secrets; print(secrets.token_hex(24))')"
db_app="$(python -c 'import secrets; print(secrets.token_hex(24))')"
db_migrate="$(python -c 'import secrets; print(secrets.token_hex(24))')"
collector="$(python -c 'import secrets; print(secrets.token_hex(24))')"
for value in "$secret" "$operator" "$viewer" "$other" "$db_app" "$db_migrate" "$collector"; do echo "::add-mask::$value"; done
kubectl -n "$namespace" create secret generic sentinel-db --from-literal=POSTGRES_PASSWORD="$secret"
accounts="$(printf '{"%s":{"tenant":"smoke","actor":"operator","role":"operator"},"%s":{"tenant":"smoke","actor":"viewer","role":"viewer"},"%s":{"tenant":"other","actor":"other","role":"viewer"},"%s":{"tenant":"smoke","actor":"collector","role":"collector"}}' "$operator" "$viewer" "$other" "$collector")"
kubectl -n "$namespace" create secret generic dataops-sentinel-runtime \
  --from-literal="SENTINEL_DATABASE_URL=postgresql://sentinel_app:$db_app@sentinel-db:5432/sentinel" \
  --from-literal="SENTINEL_ACCOUNTS=$accounts" \
  --from-literal=SENTINEL_MIGRATE_ON_STARTUP=0
kubectl -n "$namespace" apply -f scripts/deployment-smoke-db.yaml
kubectl -n "$namespace" rollout status deployment/sentinel-db --timeout=180s
pg=(kubectl -n "$namespace" exec -i deployment/sentinel-db --)
"${pg[@]}" psql -U postgres -v ON_ERROR_STOP=1 -v "app_password=$db_app" -v "migration_password=$db_migrate" <<'SQL'
CREATE ROLE sentinel_app LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'app_password';
CREATE ROLE sentinel_migrator LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'migration_password';
CREATE DATABASE sentinel OWNER sentinel_migrator;
\connect sentinel
GRANT CONNECT ON DATABASE sentinel TO sentinel_app;
GRANT USAGE ON SCHEMA public TO sentinel_app;
ALTER DEFAULT PRIVILEGES FOR ROLE sentinel_migrator IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE ON TABLES TO sentinel_app;
ALTER DEFAULT PRIVILEGES FOR ROLE sentinel_migrator IN SCHEMA public
    GRANT USAGE ON SEQUENCES TO sentinel_app;
SQL

docker build -t dataops-sentinel:0.4.0 .
kind load docker-image --name sentinel-ci dataops-sentinel:0.4.0
kubectl -n "$namespace" create secret generic staging-migration \
  --from-literal="SENTINEL_DATABASE_URL=postgresql://sentinel_migrator:$db_migrate@sentinel-db:5432/sentinel"
cat <<'YAML' | kubectl -n "$namespace" apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: sentinel-migration
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      containers:
        - name: migrate
          image: dataops-sentinel:0.4.0
          imagePullPolicy: Never
          command: ["python", "-m", "sentinel.migrate"]
          envFrom:
            - secretRef:
                name: staging-migration
YAML
if ! kubectl -n "$namespace" wait --for=condition=complete job/sentinel-migration --timeout=90s; then
  kubectl -n "$namespace" logs job/sentinel-migration
  exit 1
fi
kubectl -n "$namespace" delete secret staging-migration
"${pg[@]}" psql -U postgres -d sentinel -v ON_ERROR_STOP=1 <<'SQL'
GRANT DELETE ON ai_request_budget TO sentinel_app;
REVOKE UPDATE ON audit FROM sentinel_app;
DO $$
BEGIN
    IF has_schema_privilege('sentinel_app','public','CREATE')
       OR pg_has_role('sentinel_app','sentinel_migrator','MEMBER')
       OR (SELECT tableowner FROM pg_tables WHERE schemaname='public' AND tablename='incidents') <> 'sentinel_migrator'
    THEN
        RAISE EXCEPTION 'Runtime and migration privileges are not separated';
    END IF;
END $$;
SQL
echo "Verified runtime database identity cannot create schema objects or assume migration identity"
# Use the private release manifest with the image loaded into the CI cluster.
private_manifest="$(kubectl kustomize deploy/private)"
image_placeholder="registry.example.invalid/dataops/sentinel@sha256:$(printf '%064d' 0)"
[[ "$private_manifest" == *"$image_placeholder"* ]]
printf '%s\n' "${private_manifest//"$image_placeholder"/dataops-sentinel:0.4.0}" |
  kubectl -n "$namespace" apply -f -
test -z "$(kubectl -n "$namespace" get ingress -o name)"
test "$(kubectl -n "$namespace" get service dataops-sentinel -o jsonpath='{.spec.type}')" = ClusterIP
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

"${pg[@]}" createdb -U postgres -O sentinel_migrator sentinel_restore
"${pg[@]}" pg_dump -U postgres -Fc sentinel |
  "${pg[@]}" pg_restore -U postgres -d sentinel_restore --exit-on-error
rows="$("${pg[@]}" psql -XAt -U postgres -d sentinel_restore -v ON_ERROR_STOP=1 \
  -c "SELECT count(*) FROM audit JOIN incidents ON audit.tenant=incidents.tenant AND audit.incident=incidents.id WHERE incidents.pipeline='staging-failover'")"
test "$rows" -ge 1

# Start the same application against the isolated restored database and verify
# its public API using the restricted application role.
(
  set -e
  db_forward=
  restored_api=
  work_dir="$(mktemp -d)"
  cleanup_restore() {
    local status=$?
    if (( status )); then
      cat "$work_dir"/*.log
    fi
    for pid in "$restored_api" "$db_forward"; do
      if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; fi
    done
    rm -rf "$work_dir"
  }
  trap cleanup_restore EXIT
  kubectl -n "$namespace" port-forward service/sentinel-db 15432:5432 >"$work_dir/db.log" 2>&1 &
  db_forward=$!
  for attempt in {1..20}; do
    if grep -q 'Forwarding from 127.0.0.1' "$work_dir/db.log"; then break; fi
    sleep 1
  done
  grep -q 'Forwarding from 127.0.0.1' "$work_dir/db.log"
  export SENTINEL_DATABASE_URL="postgresql://sentinel_app:$db_app@127.0.0.1:15432/sentinel_restore"
  export SENTINEL_ACCOUNTS="$accounts"
  export SENTINEL_MIGRATE_ON_STARTUP=0
  export SENTINEL_DEMO=0 SENTINEL_MONITOR_ONLY=1 SENTINEL_VERIFY_POLL_SECONDS=0 SENTINEL_SLACK_WEBHOOKS=""
  export SENTINEL_PROBE_URL=http://127.0.0.1:13104
  python -m uvicorn sentinel.app:app --host 127.0.0.1 --port 13104 >"$work_dir/api.log" 2>&1 &
  restored_api=$!
  for attempt in {1..30}; do
    if curl -fsS "$SENTINEL_PROBE_URL/ready" >/dev/null 2>&1; then break; fi
    kill -0 "$restored_api"
    sleep 1
  done
  curl -fsS "$SENTINEL_PROBE_URL/ready"
  python scripts/deployment_probe.py read "$incident"
)
visibility="$("${pg[@]}" psql -XAt -U postgres -d sentinel -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
SET LOCAL ROLE sentinel_app;
SELECT count(*) FROM incidents;
SET LOCAL sentinel.tenant = 'smoke';
SELECT count(*) FROM incidents;
SET LOCAL sentinel.tenant = 'other';
SELECT count(*) FROM incidents;
ROLLBACK;
SQL
)"
[[ "$(printf '%s\n' "$visibility" | sed -n '/^[0-9][0-9]*$/p')" == $'0\n1\n0' ]]
echo "Verified two replicas, tenant boundaries, pod replacement, and PostgreSQL restore"

SENTINEL_BENCHMARK_TOKEN="$operator" SENTINEL_PILOT_COLLECTOR="$collector" SENTINEL_PILOT_VIEWER="$viewer" bash scripts/staging-pipeline.sh
