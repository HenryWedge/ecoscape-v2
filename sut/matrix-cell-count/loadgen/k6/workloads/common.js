// Shared helpers for the Kafka workloads; bundled into every ConfigMap.

import { Trend, Counter } from "k6/metrics";
import {
  Writer,
  SchemaRegistry,
  CODEC_GZIP,
  SCHEMA_TYPE_JSON,
  SCHEMA_TYPE_STRING,
} from "k6/x/kafka";

const brokers = (__ENV.KAFKA_BROKERS || "kafka:9092").split(",");
const topic = __ENV.KAFKA_TOPIC || "ml-input";

export const kafkaLatency = new Trend("kafka_message_latency_ms");
export const kafkaMessagesProduced = new Counter("kafka_messages_produced");
export const kafkaMessagesFailed = new Counter("kafka_messages_failed");

// Module scope = one Writer per VU; a Writer is a Go object and can't cross
// setup() boundaries (k6 serializes those to JSON).
export const writer = new Writer({ brokers, topic, compression: CODEC_GZIP });

// produce() takes byte arrays; no Schema Registry server is contacted for plain
// JSON/string types.
const schemaRegistry = new SchemaRegistry();

export function makeMatrixRecord(rows = 10, cols = 10) {
  const matrix = Array.from({ length: rows }, () =>
    Array.from({ length: cols }, () => Math.floor(Math.random() * 2)),
  );
  return { seq: Math.floor(Math.random() * 1e6), timestamp_ms: Date.now(), matrix };
}

export function produceMessage(record, tags = {}) {
  const start = Date.now();
  try {
    writer.produce({
      messages: [
        {
          key: schemaRegistry.serialize({
            data: String(record.seq),
            schemaType: SCHEMA_TYPE_STRING,
          }),
          value: schemaRegistry.serialize({
            data: record,
            schemaType: SCHEMA_TYPE_JSON,
          }),
        },
      ],
    });
    kafkaLatency.add(Date.now() - start, tags);
    kafkaMessagesProduced.add(1, tags);
  } catch (err) {
    // Don't tag err.message: unbounded Prometheus label cardinality.
    kafkaMessagesFailed.add(1, tags);
    console.error(`kafka produce failed: ${err.message}`);
  }
}
