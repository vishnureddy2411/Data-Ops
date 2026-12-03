#!/usr/bin/env bash
set -euo pipefail

docker compose --profile streaming up -d flink-jobmanager flink-taskmanager
trap 'docker compose logs flink-jobmanager flink-taskmanager; docker compose stop flink-jobmanager flink-taskmanager' EXIT
for attempt in $(seq 1 45); do
  if curl -fsS http://127.0.0.1:51881/taskmanagers | python -c 'import json,sys; assert json.load(sys.stdin)["taskmanagers"]' 2>/dev/null; then
    break
  fi
  sleep 2
done
docker compose exec -T flink-jobmanager bash -c 'cat > /tmp/sentinel-probe.sql' <<'SQL'
SET 'execution.checkpointing.interval' = '2 s';
SET 'parallelism.default' = '1';
CREATE TABLE sentinel_source (event_id BIGINT) WITH ('connector'='datagen', 'rows-per-second'='10');
CREATE TABLE sentinel_sink (event_id BIGINT) WITH ('connector'='blackhole');
INSERT INTO sentinel_sink SELECT event_id FROM sentinel_source;
SQL
docker compose exec -T flink-jobmanager ./bin/sql-client.sh -f /tmp/sentinel-probe.sql
python -m scripts.flink_smoke
