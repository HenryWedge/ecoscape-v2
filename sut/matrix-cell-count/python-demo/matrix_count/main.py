"""Reads matrix JSON from Kafka, counts 0s/1s per record, discards the result.

Python port of org.thesis.flink.demo.Main for the KEDA backend: one pod is one
consumer, and KEDA scales the Deployment. See README.md for the metric mapping.
"""

import logging
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server

from .record import from_json

DEFAULT_BROKERS = "demo-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092"

log = logging.getLogger("matrix-count")

# Counters are per pod and vanish on scale-down, so dashboards must rate() each
# series before summing.
RECORDS = Counter("matrix_records", "Records consumed from Kafka and processed.")
ZEROS = Counter("matrix_zeros", "Matrix cells equal to 0.")
ONES = Counter("matrix_ones", "Matrix cells equal to 1.")
MALFORMED = Counter("matrix_malformed_records", "Records that could not be parsed.")
ASSIGNED_PARTITIONS = Gauge(
    "matrix_consumer_assigned_partitions", "Partitions currently assigned to this pod."
)
REBALANCES = Counter(
    "matrix_consumer_rebalances", "Consumer group rebalances seen by this pod."
)
UPTIME = Gauge(
    "matrix_consumer_uptime_seconds", "Seconds since this pod joined the group."
)


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _int_env(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def build_consumer_config() -> dict:
    return {
        "bootstrap.servers": _env("KAFKA_BROKERS", DEFAULT_BROKERS),
        "group.id": _env("KAFKA_GROUP", "python-demo"),
        "client.id": _env("HOSTNAME", "python-demo"),
        # Matches Flink's OffsetsInitializer.earliest(); the ScaledObject's
        # offsetResetPolicy must agree or KEDA computes a different lag.
        "auto.offset.reset": "earliest",
        # Committing creates the group offsets that the Kafka Exporter and the
        # KEDA scaler both read; without it lag is undefined.
        "enable.auto.commit": True,
        "auto.commit.interval.ms": _int_env("KAFKA_COMMIT_INTERVAL_MS", 5000),
        # Store offsets after counting, not on delivery, so a pod killed
        # mid-batch does not commit work it never did.
        "enable.auto.offset.store": False,
        # Eager rebalancing would stop every consumer on each KEDA scaling
        # event; all group members must use the same strategy.
        "partition.assignment.strategy": "cooperative-sticky",
        # Pinned: the default is becoming KIP-848, which ignores the strategy
        # above.
        "group.protocol": "classic",
        "session.timeout.ms": _int_env("KAFKA_SESSION_TIMEOUT_MS", 45000),
        "max.poll.interval.ms": _int_env("KAFKA_MAX_POLL_INTERVAL_MS", 300000),
    }


def main() -> int:
    logging.basicConfig(
        level=_env("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )

    topic = _env("KAFKA_TOPIC", "ml-input")
    batch_size = _int_env("CONSUME_BATCH_SIZE", 500)
    # Must stay finite: consume() is a blocking C call and a pending SIGTERM is
    # only delivered once it returns.
    poll_timeout = float(_env("CONSUME_POLL_TIMEOUT_SECONDS", "1.0"))

    start_http_server(_int_env("METRICS_PORT", 9249))

    running = True

    def shutdown(signum, _frame):
        nonlocal running
        log.info("received signal %s, draining", signum)
        running = False

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    consumer = Consumer(build_consumer_config())

    def on_assign(_consumer, partitions):
        REBALANCES.inc()
        ASSIGNED_PARTITIONS.inc(len(partitions))
        log.info("assigned %d partitions", len(partitions))

    def on_revoke(_consumer, partitions):
        ASSIGNED_PARTITIONS.dec(len(partitions))
        log.info("revoked %d partitions", len(partitions))

    # The callbacks only observe; confluent-kafka assigns incrementally itself.
    consumer.subscribe([topic], on_assign=on_assign, on_revoke=on_revoke)

    started = time.monotonic()
    log.info("consuming topic=%s batch=%d", topic, batch_size)

    try:
        while running:
            messages = consumer.consume(num_messages=batch_size, timeout=poll_timeout)
            UPTIME.set(time.monotonic() - started)
            if not messages:
                continue

            # Accumulate per batch: inc(n) costs the same as inc(1).
            records = zeros = ones = malformed = 0
            # A batch spans several partitions, and an offset is stored per
            # partition: track the last processed offset of each one.
            # Storing only the batch's last message would advance a single
            # partition and leave the others' committed offsets stale, which
            # freezes the group lag above zero once the load stops.
            last_offsets = {}

            for message in messages:
                error = message.error()
                if error is not None:
                    if error.code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", error)
                    continue

                last_offsets[(message.topic(), message.partition())] = message.offset()
                record = from_json(message.value())
                records += 1
                if record.parse_error:
                    malformed += 1
                else:
                    zeros += record.zeros
                    ones += record.ones

            if records:
                RECORDS.inc(records)
                ZEROS.inc(zeros)
                ONES.inc(ones)
                if malformed:
                    MALFORMED.inc(malformed)
                # The committed offset is the next one to read, hence + 1
                # (store_offsets(message=...) adds it implicitly, offsets= does not).
                consumer.store_offsets(
                    offsets=[
                        TopicPartition(topic_name, partition, offset + 1)
                        for (topic_name, partition), offset in last_offsets.items()
                    ]
                )
    finally:
        # Commits stored offsets and leaves the group; skipping it strands this
        # pod's partitions until session.timeout.ms expires.
        log.info("closing consumer")
        consumer.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
