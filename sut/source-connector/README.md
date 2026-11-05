# MQTT-to-Kafka Connect Image Source

This project is intended to benchmark Kafka Connect while it consumes image
data delivered over MQTT and writes it to Kafka. The MQTT broker will run in
Minikube. The benchmark tool is provided separately and is not part of this
project.

## Target data flow

```text
Image files and configured offered load
        │
        ▼
MQTT publisher ──► MQTT broker in Minikube
                           │
                           ▼
                 Project MQTT Source Connector
                           │
                           ▼
                     Kafka topic
```

The publisher reads image data from files and publishes it to MQTT. Kafka
Connect subscribes through a project-specific MQTT source connector and writes
the received payloads to Kafka. The benchmark tool measures Kafka Connect
performance externally and can use the results to run subsequent tests with
different connector or worker settings.

## Offered load

The configured byte rate describes the **input load delivered by the MQTT
publisher**, measured as image-payload bytes published per second. It is a
workload setting used to apply load to Kafka Connect; it is not a guaranteed
Kafka output rate or a throughput guarantee. The rate should be defined
explicitly as payload bytes per second, excluding MQTT protocol overhead and
Kafka record overhead.

For a target rate `R` bytes/second and images with payload sizes `S`, the
publisher should pace messages so the aggregate published payload rate
approaches `R`. With a fixed image size `S`, this corresponds to approximately
`R / S` images per second. Actual achieved input rate should be measured and
reported by the load-generation/benchmark setup.

## Delivery semantics

The initial workload uses **fire-and-forget** MQTT publishing. The source
connector does not acknowledge Kafka delivery back to the publisher. Runs
should therefore record the achieved MQTT input rate and Kafka output results;
the configured offered rate alone does not prove that every message reached
Kafka. Messages should carry a unique identifier and publication timestamp so
the benchmark can identify missing or duplicate records and calculate
end-to-end latency.

## Payload and Kafka record

Image payloads are binary and should be passed through unchanged as Kafka
record values. They must not be decoded as UTF-8 text or Base64-encoded unless a
future test explicitly requires that transformation. Include a stable message
identifier and source timestamp as record metadata or headers so records can
be correlated with the MQTT publications. The current connector preserves only
the raw image bytes, so this correlation envelope is still future work.

## MQTT-Kafka connector implementation

The project-specific MQTT source connector subscribes to the configured MQTT
broker and topic, then forwards each image payload unchanged as a binary Kafka
record. Its configuration exposes the broker connection, MQTT subscription,
shared-subscription group, destination Kafka topic, MQTT QoS, and a configurable
`mqtt.drop.rate` from `0.0` to `1.0` (default `0.0`). At nonzero rates the
connector intentionally discards the configured fraction of received frames
before queueing them for Kafka. It increments the drop metric and forwards all
other binary payloads unchanged. The connector uses Eclipse Paho's asynchronous
MQTT 3.1.1 client and defaults to QoS 0. It can
provide up to `tasks.max` tasks. Tasks join the same MQTT shared subscription,
so the broker distributes messages between tasks rather than delivering each
message to all of them. Each task uses its task ID in its Kafka Connect source
partition and queues received records for Kafka Connect's `poll()` method.

Example connector configuration:

```json
{
  "name": "mqtt-image-source",
  "config": {
    "connector.class": "com.example.connect.mqttsource.MqttSourceConnector",
    "tasks.max": "3",
    "mqtt.broker.uri": "tcp://mqtt-broker:1883",
    "mqtt.topic": "images/#",
    "mqtt.shared.subscription.group": "mqtt-image-source",
    "kafka.topic": "mqtt-images",
    "mqtt.qos": "0",
    "mqtt.drop.rate": "0.0"
  }
}
```

The plugin JAR must be available to the Connect worker. The Maven package
configuration bundles the Paho runtime dependency into the connector JAR.
See [TODO.md](TODO.md) for remaining implementation and deployment work.

## Minikube test environment

The `k8s/` directory contains a baseline Strimzi deployment for Kafka and Kafka
Connect, plus a Mosquitto broker, for Minikube. The Kafka Connect image includes
the MQTT connector plugin; the connector custom resource points at the in-cluster
broker service and the `mqtt-images` destination topic. The image publisher is
not included. See [k8s/README.md](k8s/README.md) for prerequisites, build and
deploy commands, and cleanup.

## Current project status

The project contains a minimal Java 17 Kafka Connect **file source connector**
and an initial MQTT source connector. The file connector reads a UTF-8 text
file line by line and emits each line as a string record. The MQTT connector
forwards subscribed MQTT message payloads as binary Kafka record values. The
MQTT connector can start up to `tasks.max` tasks using an MQTT shared
subscription. Minikube configures a maximum of three tasks and three destination
topic partitions; the initial `tasksMax` is one so the remediator can scale up.
The task exports MQTT-received bytes/records, Kafka-confirmed bytes/records,
unconfirmed/dropped records, and a histogram of MQTT-receipt-to-Kafka-acknowledgement
latency through Kafka Connect JMX and Strimzi's JMX Prometheus Exporter.
The image publisher is not part of the base deployment; an
experimental k6 MQTT publisher is available under `load/mqtt/`.

The connector plugin can be built with Maven:

```bash
mvn package
```

The plugin JAR is created at
`target/source-connector-1.0.0-SNAPSHOT.jar` and includes the Paho MQTT runtime
dependency. It requires a Kafka Connect worker compatible with Kafka Connect
API 3.9.1. The Kubernetes Dockerfile copies this JAR into the worker's
`plugin.path`.
