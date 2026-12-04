"""Poll configured Prometheus and Flink endpoints and publish normalized evidence."""

import argparse
import hashlib
import json
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Literal
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from pydantic import AnyHttpUrl, BaseModel, Field, ValidationError

LOG = logging.getLogger(__name__)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, new_url):
        return None


def request_json(url, token=None, data=None, *, method=None, content_type="application/json"):
    headers = {"Accept": "application/json"}
    body = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if data is not None:
        body = json.dumps(data).encode()
        headers["Content-Type"] = content_type
    with build_opener(NoRedirect()).open(Request(url, data=body, headers=headers, method=method), timeout=10) as response:
        content = response.read(8_000_001)
        if len(content) > 8_000_000:
            raise ValueError("Endpoint response exceeds eight megabytes")
        return json.loads(content)


class Endpoint(BaseModel):
    url: AnyHttpUrl
    token_env: str | None = None

    def call(self, path, data=None):
        token = os.environ[self.token_env] if self.token_env else None
        return request_json(str(self.url).rstrip("/") + path, token, data)


class Monitor(BaseModel):
    pipeline: str = Field(min_length=1, max_length=200)
    resource: str = Field(min_length=1, max_length=200)

    def signal(self, source, name, threshold, value, observed):
        timestamp = observed.isoformat(timespec="microseconds")
        identifier = json.dumps((self.pipeline, source, name, self.resource, timestamp))
        return {
            "event_id": hashlib.sha256(identifier.encode()).hexdigest(),
            "pipeline": self.pipeline, "source": source, "signal": name,
            "resource": self.resource, "value": value, "threshold": threshold, "timestamp": timestamp,
        }


class Prometheus(Monitor, Endpoint):
    kind: Literal["prometheus"]
    source: Literal["kafka", "flink", "kubernetes", "iceberg"]
    metric: Literal["consumer_lag", "backpressure", "checkpoint_failures", "pod_restarts", "freshness_delay"]
    query: str
    threshold: float = Field(ge=0, allow_inf_nan=False)

    def poll(self, observed):
        epoch = observed.timestamp()
        query = urlencode({"query": self.query, "time": f"{epoch:.6f}"})
        response = self.call("/api/v1/query?" + query)
        if response.get("status") != "success":
            raise ValueError("Prometheus query failed")
        data = response["data"]
        if data["resultType"] == "vector" and len(data["result"]) == 1:
            sample = data["result"][0]["value"]
        elif data["resultType"] == "scalar":
            sample = data["result"]
        else:
            raise ValueError("Prometheus query must return a scalar or one labeled series")
        yield self.signal(self.source, self.metric, self.threshold, float(sample[1]), observed)


class Flink(Monitor, Endpoint):
    kind: Literal["flink"]
    job_id: str = Field(pattern=r"^[0-9a-fA-F]{32}$")
    checkpoint_failure_threshold: int = Field(default=0, ge=0)
    backpressure_threshold: float = Field(default=0.65, ge=0, le=1)

    def poll(self, observed):
        job_path = "/jobs/" + quote(self.job_id, safe="")
        checkpoints = self.call(job_path + "/checkpoints")
        history = checkpoints["history"]
        terminal = [entry for entry in history if entry["status"] in {"COMPLETED", "FAILED"}]
        for entry in reversed(terminal[:2]):
            failed = entry["status"] == "FAILED"
            timestamp = entry.get("failure_timestamp" if failed else "latest_ack_timestamp", -1)
            if timestamp > 0:
                completed = datetime.fromtimestamp(timestamp / 1000, UTC)
                yield self.signal("flink", "checkpoint_failures", self.checkpoint_failure_threshold,
                                  int(failed), completed)
        ratios = []
        for vertex in self.call(job_path)["vertices"]:
            path = job_path + "/vertices/" + quote(vertex["id"], safe="") + "/backpressure"
            data = self.call(path)
            if data.get("status") == "ok":
                ratios.extend(float(task["ratio"]) for task in data["subtasks"])
        if ratios:
            yield self.signal("flink", "backpressure", self.backpressure_threshold, max(ratios), observed)


class Kafka(Monitor):
    kind: Literal["kafka"]
    bootstrap_servers: str
    group: str
    topic: str
    threshold: int = Field(ge=0)
    client_config_env: str | None = None

    def poll(self, observed):
        from confluent_kafka import Consumer, KafkaException, TopicPartition
        from confluent_kafka.admin import AdminClient, OffsetSpec

        options = json.loads(os.environ[self.client_config_env]) if self.client_config_env else {}
        connection = {**options, "bootstrap.servers": self.bootstrap_servers}
        client = AdminClient(connection)
        try:
            metadata = client.list_topics(timeout=10)
            topic = metadata.topics.get(self.topic)
            if not topic or topic.error or not topic.partitions:
                raise ValueError("Kafka topic metadata is unavailable")
            partitions = [TopicPartition(self.topic, index) for index in topic.partitions]
            # OffsetFetch works without joining the group or consuming records.
            consumer = Consumer({**connection, "group.id": self.group, "enable.auto.commit": False})
            try:
                committed = consumer.committed(partitions, timeout=10)
            finally:
                consumer.close()
            offsets = {item.partition: item.offset for item in committed
                       if item.topic == self.topic and not item.error and item.offset >= 0}
            if set(offsets) != set(topic.partitions):
                raise ValueError("Kafka group has no committed offset for one or more partitions")
            requested = {TopicPartition(self.topic, index): OffsetSpec.latest() for index in offsets}
            latest = client.list_offsets(requested, request_timeout=10)
            lag = sum(max(0, future.result(11).offset - offsets[partition.partition])
                      for partition, future in latest.items())
        except KafkaException as error:
            raise ValueError("Kafka offset query failed") from error
        yield self.signal("kafka", "consumer_lag", self.threshold, lag, observed)


class Kubernetes(Monitor, Endpoint):
    kind: Literal["kubernetes"]
    namespace: str = Field(pattern=r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")
    deployment: str = Field(pattern=r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$")

    def poll(self, observed):
        path = f"/apis/apps/v1/namespaces/{quote(self.namespace, safe='')}"
        deployment = self.call(path + "/deployments/" + quote(self.deployment, safe=""))
        info = deployment["metadata"]
        revision_key = "deployment.kubernetes.io/revision"
        revision = info.get("annotations", {}).get(revision_key)
        if not revision:
            return
        selector = deployment["spec"]["selector"]
        if selector.get("matchExpressions") or not selector.get("matchLabels"):
            raise ValueError("Kubernetes collector requires a matchLabels deployment selector")
        labels = sorted(selector["matchLabels"].items())
        query = urlencode({"labelSelector": ",".join(f"{key}={value}" for key, value in labels)})
        replicas = self.call(path + "/replicasets?" + query)["items"]
        for replica in replicas:
            metadata = replica["metadata"]
            owned = any(owner.get("controller") is True and owner["uid"] == info["uid"]
                        for owner in metadata.get("ownerReferences", []))
            if owned and metadata.get("annotations", {}).get(revision_key) == revision:
                created = datetime.fromisoformat(metadata["creationTimestamp"])
                yield self.signal("kubernetes", "deployment", 0, int(revision), created)
                return


class Iceberg(Monitor, Endpoint):
    kind: Literal["iceberg"]
    namespace: list[str] = Field(min_length=1)
    table: str = Field(min_length=1)
    prefix: str = ""
    freshness_threshold_seconds: int = Field(ge=0)

    def poll(self, observed):
        prefix = "/" + quote(self.prefix, safe="") if self.prefix else ""
        namespace = quote("\x1f".join(self.namespace), safe="")
        path = f"/v1{prefix}/namespaces/{namespace}/tables/{quote(self.table, safe='')}"
        metadata = self.call(path)["metadata"]
        snapshot_id = metadata.get("current-snapshot-id")
        current = next((snapshot for snapshot in metadata.get("snapshots", [])
                        if snapshot["snapshot-id"] == snapshot_id), None)
        if current is None:
            raise ValueError("Iceberg table has no current snapshot timestamp")
        committed = datetime.fromtimestamp(current["timestamp-ms"] / 1000, UTC)
        if committed > observed:
            raise ValueError("Iceberg snapshot timestamp is in the future")
        yield self.signal("iceberg", "freshness_delay", self.freshness_threshold_seconds,
                          (observed - committed).total_seconds(), observed)


class Settings(BaseModel):
    sentinel: Endpoint
    interval_seconds: float = Field(default=30, ge=1, allow_inf_nan=False)
    monitors: list[Annotated[Prometheus | Flink | Kafka | Kubernetes | Iceberg, Field(discriminator="kind")]] = Field(min_length=1)


def collect(settings):
    observed = datetime.now(UTC)
    failed = False
    for monitor in settings.monitors:
        try:
            for reading in monitor.poll(observed):
                settings.sentinel.call("/api/evidence", reading)
        except (HTTPError, URLError, TimeoutError, ValueError, KeyError, TypeError) as error:
            LOG.error("Collector failed for %s / %s (%s%s)", monitor.pipeline, monitor.resource,
                      type(error).__name__, f" {error.code}" if isinstance(error, HTTPError) else "")
            failed = True
    return failed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        settings = Settings.model_validate_json(args.config.read_text())
    except (OSError, ValidationError) as error:
        parser.error(f"Cannot load collector configuration ({type(error).__name__})")
    while True:
        failed = collect(settings)
        if args.once:
            return int(failed)
        time.sleep(settings.interval_seconds)


if __name__ == "__main__":
    raise SystemExit(main())
