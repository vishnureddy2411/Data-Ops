import os
import time
from datetime import UTC, datetime
from unittest import TestCase, skipUnless
from uuid import uuid4

from sentinel.collector import Kafka


@skipUnless(os.getenv("SENTINEL_TEST_KAFKA"), "Kafka broker not configured")
class KafkaIntegration(TestCase):
    def test_lag_uses_broker_end_offsets_and_group_commits(self):
        from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
        from confluent_kafka.admin import AdminClient, NewTopic

        bootstrap = os.environ["SENTINEL_TEST_KAFKA"]
        topic = "sentinel-test-" + uuid4().hex
        group = topic + "-group"
        admin = AdminClient({"bootstrap.servers": bootstrap, "log_level": 0})
        deadline = time.monotonic() + 100
        while time.monotonic() < deadline:
            try:
                cluster = admin.describe_cluster(request_timeout=5).result(6)
                if cluster.controller is not None and cluster.nodes:
                    break
            except (KafkaException, TimeoutError):
                pass
            time.sleep(1)
        else:
            self.fail(f"Kafka controller did not become ready at {bootstrap}")
        admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)],
                            request_timeout=20)[topic].result(21)
        producer = Producer({"bootstrap.servers": bootstrap})
        for partition, count in enumerate((3, 5)):
            for index in range(count):
                producer.produce(topic, value=str(index).encode(), partition=partition)
        self.assertEqual(producer.flush(15), 0)
        monitor = Kafka(kind="kafka", bootstrap_servers=bootstrap, group=group, topic=topic,
                        pipeline="payments", resource=f"kafka/{topic}", threshold=4)
        with self.assertRaisesRegex(ValueError, "no committed offset|Kafka offset query failed"):
            list(monitor.poll(datetime.now(UTC)))

        consumer = Consumer({
            "bootstrap.servers": bootstrap, "group.id": group,
            "enable.auto.commit": False, "auto.offset.reset": "earliest",
        })
        self.addCleanup(consumer.close)
        consumer.subscribe([topic])
        deadline = time.monotonic() + 35
        while len(consumer.assignment()) < 2 and time.monotonic() < deadline:
            consumer.poll(0.5)
        self.assertEqual(len(consumer.assignment()), 2, "Kafka group assignment did not stabilize")

        def commit(offsets):
            retriable = {KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                         KafkaError.COORDINATOR_NOT_AVAILABLE, KafkaError.REBALANCE_IN_PROGRESS}
            deadline = time.monotonic() + 25
            while True:
                try:
                    consumer.commit(offsets=offsets, asynchronous=False)
                    return
                except KafkaException as error:
                    if error.args[0].code() not in retriable or time.monotonic() >= deadline:
                        raise
                    consumer.poll(0.5)

        commit([TopicPartition(topic, 0, 1)])
        with self.assertRaisesRegex(ValueError, "no committed offset"):
            list(monitor.poll(datetime.now(UTC)))
        commit([TopicPartition(topic, 0, 1), TopicPartition(topic, 1, 2)])
        reading, = monitor.poll(datetime.now(UTC))
        self.assertEqual(reading["signal"], "consumer_lag")
        self.assertEqual(reading["value"], 5)
        self.assertEqual(reading["threshold"], 4)
