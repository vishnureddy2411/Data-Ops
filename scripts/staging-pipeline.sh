#!/usr/bin/env bash
set -euo pipefail

compose=(docker compose -p sentinel-pilot -f compose.yaml -f scripts/staging-pipeline.compose.yaml --profile streaming)
work_dir="$(mktemp -d)"
forward_pid=
cleanup() {
  local status=$?
  if (( status )); then
    "${compose[@]}" logs --tail 60 || true
    if [[ -f "$work_dir/port-forward.log" ]]; then cat "$work_dir/port-forward.log"; fi
  fi
  if [[ -n "$forward_pid" ]]; then kill "$forward_pid" 2>/dev/null || true; fi
  "${compose[@]}" down --volumes
  rm -f "$work_dir/kafka.jar" "$work_dir/port-forward.log" "$work_dir/wikimedia.json"
  rmdir "$work_dir"
}
trap cleanup EXIT

sql=scripts/staging-pipeline.sql
live=false
if [[ "${1:-}" == "--wikimedia" ]]; then
  sql=scripts/wikimedia-pilot.sql
  export SENTINEL_PILOT_WIKIMEDIA="$work_dir/wikimedia.json"
  python -m scripts.wikimedia_pilot "$SENTINEL_PILOT_WIKIMEDIA"
elif [[ "${1:-}" == "--wikimedia-live" && $# == 1 ]]; then
  : "${SENTINEL_PILOT_URL:?Set the URL of your monitor-only Sentinel instance}"
  sql=scripts/wikimedia-pilot.sql
  live=true
elif (( $# )); then
  echo "Usage: $0 [--wikimedia | --wikimedia-live]" >&2
  exit 2
fi

"${compose[@]}" up -d kafka flink-jobmanager flink-taskmanager
if "$live"; then
  python -c 'from scripts.staging_pipeline import prepare; prepare(seed=False)'
else
  python -m scripts.staging_pipeline prepare
fi
connector=https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar
if ! curl -fsSL --retry 3 "$connector" -o "$work_dir/kafka.jar"; then
  mirror="https://maven-central.storage-download.googleapis.com${connector#https://repo.maven.apache.org}"
  curl -fsSL --retry 3 "$mirror" -o "$work_dir/kafka.jar"
fi
printf '%s  %s\n' b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e "$work_dir/kafka.jar" | sha256sum -c -
"${compose[@]}" cp "$work_dir/kafka.jar" flink-jobmanager:/tmp/sentinel-kafka.jar
"${compose[@]}" cp "$sql" flink-jobmanager:/tmp/staging-pipeline.sql
"${compose[@]}" exec -T flink-jobmanager ./bin/sql-client.sh -j /tmp/sentinel-kafka.jar -f /tmp/staging-pipeline.sql
if [[ -z "${SENTINEL_PILOT_URL:-}" ]]; then
  kubectl --namespace=sentinel-ha port-forward service/dataops-sentinel 31104:3000 >"$work_dir/port-forward.log" 2>&1 &
  forward_pid=$!
fi
if "$live"; then
  python -X faulthandler -m scripts.wikimedia_live
  exit
fi
python -X faulthandler -m scripts.staging_pipeline observe
if [[ -n "${SENTINEL_BENCHMARK_TOKEN:-}" ]]; then
  python -m scripts.benchmark --url "${SENTINEL_PILOT_URL:-http://127.0.0.1:31104}" --pipelines 96 --workers 8 --max-p95-ms 3000
fi
