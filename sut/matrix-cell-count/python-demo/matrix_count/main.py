"""Python port of the Flink job for the KEDA backend: one pod is one consumer."""

import logging
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server

from .record import from_json

log = logging.getLogger("matrix-count")

# Per pod and reset on scale-down, so dashboards must rate() before summing.
RECORDS = Counter("matrix_records", "Records consumed from Kafka and processed.")
ZEROS = Counter("matrix_zeros", "Matrix cells equal to 0.")
ONES = Counter("matrix_ones", "Matrix cells equal to 1.")
MALFORMED = Counter("matrix_malformed_records", "Records that could not be parsed.")
RESULTS = Counter("matrix_results", "Results written to the output topic.")
PROCESSING = Counter("matrix_processing_seconds", "Time spent parsing, simulating and serialising.")
WORK_ITERATIONS = Gauge("matrix_work_iterations", "Game of Life generations per record.")
ASSIGNED_PARTITIONS = Gauge("matrix_consumer_assigned_partitions", "Partitions assigned to this pod.")
REBALANCES = Counter("matrix_consumer_rebalances", "Consumer group rebalances seen by this pod.")
UPTIME = Gauge("matrix_consumer_uptime_seconds", "Seconds since this pod joined the group.")


def env(name: str, default):
    return type(default)(os.environ.get(name, default))


BROKERS = env("KAFKA_BROKERS", "demo-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092")
CLIENT_ID = env("HOSTNAME", "python-demo")

CONSUMER_CONFIG = {
    "bootstrap.servers": BROKERS,
    "group.id": env("KAFKA_GROUP", "python-demo"),
    "client.id": CLIENT_ID,
    # Must match the ScaledObject's offsetResetPolicy.
    "auto.offset.reset": "earliest",
    # Commits create the group offsets that KEDA and the Kafka Exporter read lag from.
    "enable.auto.commit": True,
    "auto.commit.interval.ms": env("KAFKA_COMMIT_INTERVAL_MS", 5000),
    # Offsets are stored manually once a batch's results are acknowledged.
    "enable.auto.offset.store": False,
    # Eager rebalancing would stop every consumer on each scaling event.
    "partition.assignment.strategy": "cooperative-sticky",
    # KIP-848, the upcoming default, ignores the assignment strategy.
    "group.protocol": "classic",
    "session.timeout.ms": env("KAFKA_SESSION_TIMEOUT_MS", 45000),
    "max.poll.interval.ms": env("KAFKA_MAX_POLL_INTERVAL_MS", 300000),
}

PRODUCER_CONFIG = {"bootstrap.servers": BROKERS, "client.id": CLIENT_ID, "compression.type": "lz4"}


def main() -> int:
    logging.basicConfig(
        level=env("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    topic = env("KAFKA_TOPIC", "ml-input")
    output_topic = env("KAFKA_OUTPUT_TOPIC", "ml-output")
    batch_size = env("CONSUME_BATCH_SIZE", 500)
    work_iterations = env("WORK_ITERATIONS", 0)
    # Must stay finite: SIGTERM is only handled once consume() returns.
    poll_timeout = env("CONSUME_POLL_TIMEOUT_SECONDS", 1.0)

    WORK_ITERATIONS.set(work_iterations)
    start_http_server(env("METRICS_PORT", 9249))

    running = True

    def shutdown(signum, _frame):
        nonlocal running
        log.info("received signal %s, draining", signum)
        running = False

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    consumer = Consumer(CONSUMER_CONFIG)
    producer = Producer(PRODUCER_CONFIG)
    delivery_errors = []

    def on_delivery(error, _message):
        if error is not None:
            delivery_errors.append(error)

    def on_assign(_consumer, partitions):
        REBALANCES.inc()
        ASSIGNED_PARTITIONS.inc(len(partitions))
        log.info("assigned %d partitions", len(partitions))

    def on_revoke(_consumer, partitions):
        ASSIGNED_PARTITIONS.dec(len(partitions))
        log.info("revoked %d partitions", len(partitions))

    consumer.subscribe([topic], on_assign=on_assign, on_revoke=on_revoke)
    started = time.monotonic()
    log.info("consuming topic=%s output_topic=%s batch=%d work_iterations=%d",
             topic, output_topic, batch_size, work_iterations)

    try:
        while running:
            messages = consumer.consume(num_messages=batch_size, timeout=poll_timeout)
            UPTIME.set(time.monotonic() - started)
            records = zeros = ones = malformed = 0
            processing = 0.0
            # Last offset per partition; storing only the batch's last one leaves the others' lag stale.
            last_offsets = {}

            for message in messages:
                error = message.error()
                if error is not None:
                    if error.code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", error)
                    continue
                last_offsets[(message.topic(), message.partition())] = message.offset()
                start = time.perf_counter()
                record = from_json(message.value(), work_iterations)
                processing += time.perf_counter() - start
                records += 1
                if record.parse_error:
                    malformed += 1
                    continue
                zeros += record.zeros
                ones += record.ones
                while True:
                    try:
                        producer.produce(output_topic, record.result, on_delivery=on_delivery)
                        break
                    except BufferError:
                        producer.poll(0.1)

            if not records:
                continue
            # At-least-once: offsets are stored only after every result is acknowledged.
            producer.flush()
            if delivery_errors:
                raise RuntimeError(f"result delivery failed: {delivery_errors[0]}")
            RECORDS.inc(records)
            RESULTS.inc(records - malformed)
            PROCESSING.inc(processing)
            ZEROS.inc(zeros)
            ONES.inc(ones)
            MALFORMED.inc(malformed)
            # The committed offset is the next one to read.
            consumer.store_offsets(offsets=[
                TopicPartition(t, p, offset + 1) for (t, p), offset in last_offsets.items()
            ])
    finally:
        # Commits and leaves the group, else the partitions stall until session.timeout.ms.
        log.info("closing consumer")
        consumer.close()
        producer.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
