#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
compose=(docker compose -p sentinel-pulse -f compose.yaml -f scripts/staging-pipeline.compose.yaml --profile streaming)
"${compose[@]}" up -d kafka flink-jobmanager flink-taskmanager
python - <<'PY'
from confluent_kafka import KafkaException
from confluent_kafka.admin import NewTopic
from scripts.staging_pipeline import admin, wait_until, FLINK
from sentinel.collector import request_json
client = admin()
wait_until("Kafka controller", lambda: client.describe_cluster(request_timeout=5).result(6).controller)
for topic, settings in (("pulse-edits", {"retention.ms": "86400000"}),
                        ("pulse-summaries", {"cleanup.policy": "compact,delete", "retention.ms": "86400000"})):
    try:
        client.create_topics([NewTopic(topic, 1, 1, config=settings)], request_timeout=20)[topic].result(21)
    except KafkaException as error:
        if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
            raise
wait_until("Flink task manager", lambda: request_json(FLINK + "/taskmanagers")["taskmanagers"])
PY
if curl -fsS http://127.0.0.1:51881/jobs/overview | jq -e 'any(.jobs[]; .name == "wikipedia-edit-pulse" and (.state == "RUNNING" or .state == "RESTARTING"))' >/dev/null; then
  exit 0
fi
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
connector=org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar
if ! curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/$connector" -o "$scratch/kafka.jar"; then
  curl -fsSL --retry 3 "https://maven-central.storage-download.googleapis.com/maven2/$connector" -o "$scratch/kafka.jar"
fi
printf '%s  %s\n' b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e "$scratch/kafka.jar" | sha256sum -c -
"${compose[@]}" cp "$scratch/kafka.jar" flink-jobmanager:/tmp/pulse-kafka.jar
"${compose[@]}" cp pulse/pipeline.sql flink-jobmanager:/tmp/pulse.sql
"${compose[@]}" exec -T flink-jobmanager ./bin/sql-client.sh -j /tmp/pulse-kafka.jar -f /tmp/pulse.sql
