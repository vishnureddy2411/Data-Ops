#!/usr/bin/env bash
set -euo pipefail
scratch="$(mktemp -d)"
compose=(docker compose -p sentinel-pulse -f compose.yaml -f scripts/staging-pipeline.compose.yaml --profile streaming)
pids=()
cleanup() {
  local result=$?
  if (( result )); then
    tail -30 "$scratch"/*.log || true
    "${compose[@]}" logs --tail 35 || true
  fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  "${compose[@]}" down --volumes
  rm -rf "$scratch"
}
trap cleanup EXIT
install -d "$scratch/public"
install -m 0644 pulse/public/{index.html,pulse.css,pulse.js} "$scratch/public/"
export SENTINEL_DB="$scratch/sentinel.db" SENTINEL_DEMO=0 SENTINEL_MONITOR_ONLY=1
export PULSE_SENTINEL_URL=http://127.0.0.1:31106 PULSE_PUBLIC_URL=http://127.0.0.1:31107
export PULSE_COLLECTOR_TOKEN="$(openssl rand -hex 24)"
export PULSE_VIEWER_TOKEN="$(openssl rand -hex 24)"
export SENTINEL_ACCOUNTS="$(jq -cn '{(env.PULSE_COLLECTOR_TOKEN):{tenant:"pulse",actor:"collector",role:"collector"},(env.PULSE_VIEWER_TOKEN):{tenant:"pulse",actor:"viewer",role:"viewer"}}')"
export SENTINEL_EXPECTED_SOURCES='{"pulse":[{"pipeline":"wikipedia-edit-pulse","source":"kafka","resource":"kafka/pulse-edits","signal":"consumer_lag","max_age_seconds":90},{"pipeline":"wikipedia-edit-pulse","source":"flink","resource":"flink/wikipedia-edit-pulse","signal":"checkpoint_failures","max_age_seconds":120},{"pipeline":"wikipedia-edit-pulse","source":"kafka","resource":"kafka/pulse-summaries","signal":"freshness_delay","max_age_seconds":90}]}'
bash pulse/start.sh
python -m uvicorn sentinel.app:app --host 127.0.0.1 --port 31106 >"$scratch/sentinel.log" 2>&1 &
pids+=("$!")
curl -fsS --retry 15 --retry-delay 1 --retry-all-errors "$PULSE_SENTINEL_URL/ready"
python -m http.server --bind 127.0.0.1 --directory "$scratch/public" 31107 >"$scratch/public.log" 2>&1 &
pids+=("$!")
for mode in snapshot monitor; do
  python -m pulse.run "$mode" --snapshot "$scratch/public/data.json" >"$scratch/$mode.log" 2>&1 &
  pids+=("$!")
done
export PULSE_SNAPSHOT_PID="${pids[2]}"
export PULSE_PUBLIC_SNAPSHOT="$scratch/public/data.json"
python -m scripts.pulse_release_smoke
