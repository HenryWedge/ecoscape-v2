package com.example.connect.mqttsource;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.CumulativeSum;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.eclipse.paho.client.mqttv3.IMqttActionListener;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class MqttSourceTask extends SourceTask {
    private static final Logger LOGGER = Logger.getLogger(MqttSourceTask.class.getName());
    private static final int MESSAGE_QUEUE_CAPACITY = 10_000;
    private static final int MAXIMUM_RECORDS_PER_POLL = 100;
    private static final String SEQUENCE_OFFSET_KEY = "sequence";
    private static final String MQTT_TOPIC_PARTITION_KEY = "mqtt.topic";
    static final String TASK_ID_CONFIG = "task.id";
    private static final String METRIC_GROUP = "mqtt-source-connector-metrics";
    private static final double[] LATENCY_BUCKET_BOUNDARIES_SECONDS = {
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0
    };

    private final BlockingQueue<SourceRecord> receivedRecords =
            new ArrayBlockingQueue<>(MESSAGE_QUEUE_CAPACITY);
    private final AtomicLong nextSequenceNumber = new AtomicLong();
    private final ConcurrentMap<Long, RecordTiming> recordTimings = new ConcurrentHashMap<>();
    private volatile boolean stopping;
    private MqttAsyncClient mqttClient;
    private String mqttTopic;
    private String sharedSubscriptionGroup;
    private String taskId;
    private String kafkaTopic;
    private int mqttQos;
    private double mqttDropRate;
    private Map<String, ?> sourcePartition;
    private Metrics metrics;
    private Sensor bytesReceivedSensor;
    private Sensor recordsReceivedSensor;
    private Sensor bytesEmittedSensor;
    private Sensor recordsEmittedSensor;
    private Sensor recordLatencySumSensor;
    private Sensor recordLatencyCountSensor;
    private Sensor droppedRecordsSensor;
    private List<LatencyBucket> recordLatencyBuckets;

    @Override
    public void start(Map<String, String> properties) {
        Map<String, Object> parsedProperties = MqttSourceConfig.parse(properties);
        String brokerUri = (String) parsedProperties.get(MqttSourceConfig.BROKER_URI_CONFIG);
        mqttTopic = (String) parsedProperties.get(MqttSourceConfig.MQTT_TOPIC_CONFIG);
        sharedSubscriptionGroup = (String) parsedProperties.get(
                MqttSourceConfig.MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG);
        kafkaTopic = (String) parsedProperties.get(MqttSourceConfig.KAFKA_TOPIC_CONFIG);
        mqttQos = (Integer) parsedProperties.get(MqttSourceConfig.MQTT_QOS_CONFIG);
        mqttDropRate = (Double) parsedProperties.get(MqttSourceConfig.MQTT_DROP_RATE_CONFIG);
        taskId = properties.get(TASK_ID_CONFIG);
        if (taskId == null || taskId.isBlank()) {
            throw new ConnectException("Task configuration is missing a task ID");
        }
        sourcePartition = Map.of(
                MQTT_TOPIC_PARTITION_KEY, brokerUri + ":" + mqttTopic,
                "mqtt.shared.subscription.group", sharedSubscriptionGroup,
                "task.id", taskId);
        initializeMetrics();
        restoreSequenceNumber();

        try {
            mqttClient = new MqttAsyncClient(
                    brokerUri,
                    "kafka-connect-mqtt-source-" + UUID.randomUUID(),
                    new MemoryPersistence());
            mqttClient.setCallback(new SourceMqttCallback());

            MqttConnectOptions connectOptions = new MqttConnectOptions();
            connectOptions.setCleanSession(true);
            connectOptions.setAutomaticReconnect(true);
            mqttClient.connect(connectOptions).waitForCompletion();
            subscribeToTopic(true);
        } catch (MqttException exception) {
            closeMqttClient();
            throw new ConnectException("Unable to connect or subscribe to MQTT broker " + brokerUri, exception);
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        SourceRecord firstRecord = receivedRecords.poll(1, TimeUnit.SECONDS);
        if (firstRecord == null) {
            return List.of();
        }

        List<SourceRecord> records = new ArrayList<>(MAXIMUM_RECORDS_PER_POLL);
        records.add(firstRecord);
        receivedRecords.drainTo(records, MAXIMUM_RECORDS_PER_POLL - 1);
        return records;
    }

    @Override
    public void stop() {
        stopping = true;
        closeMqttClient();
        if (metrics != null) {
            metrics.close();
            metrics = null;
        }
    }

    @Override
    public void commitRecord(SourceRecord record, org.apache.kafka.clients.producer.RecordMetadata metadata) {
        Object sequenceValue = record.sourceOffset().get(SEQUENCE_OFFSET_KEY);
        if (!(sequenceValue instanceof Number sequenceNumber)) {
            return;
        }

        RecordTiming recordTiming = recordTimings.remove(sequenceNumber.longValue());
        if (recordTiming == null) {
            return;
        }

        if (metadata != null && recordLatencyCountSensor != null) {
            double latencySeconds = (System.nanoTime() - recordTiming.receiveTimeNanos()) / 1_000_000_000.0;
            recordLatencySumSensor.record(latencySeconds);
            recordLatencyCountSensor.record(1);
            for (LatencyBucket latencyBucket : recordLatencyBuckets) {
                if (latencySeconds <= latencyBucket.boundarySeconds()) {
                    latencyBucket.sensor().record(1);
                }
            }
            bytesEmittedSensor.record(recordTiming.payloadSize());
            recordsEmittedSensor.record();
        }
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    private void restoreSequenceNumber() {
        Map<String, ?> savedOffset = context.offsetStorageReader().offset(sourcePartition);
        if (savedOffset == null) {
            return;
        }

        Object savedSequenceNumber = savedOffset.get(SEQUENCE_OFFSET_KEY);
        if (!(savedSequenceNumber instanceof Number)) {
            throw new ConnectException("Saved MQTT offset does not contain a numeric sequence");
        }
        nextSequenceNumber.set(((Number) savedSequenceNumber).longValue() + 1);
    }

    private void initializeMetrics() {
        Map<String, String> tags = new LinkedHashMap<>();
        tags.put("connector", "mqtt-source");
        tags.put("task", taskId);
        tags.put("topic", kafkaTopic);
        metrics = new Metrics(new MetricConfig(),
                List.of(new org.apache.kafka.common.metrics.JmxReporter("kafka.connect")),
                org.apache.kafka.common.utils.Time.SYSTEM);

        bytesReceivedSensor = createCounterSensor("bytes-received", "MQTT payload bytes received", "mqtt_source_received_payload_bytes_total", tags);
        recordsReceivedSensor = createCounterSensor("records-received", "MQTT records received", "mqtt_source_received_records_total", tags);
        bytesEmittedSensor = createCounterSensor("bytes-emitted", "Kafka-confirmed payload bytes", "mqtt_source_kafka_confirmed_payload_bytes_total", tags);
        recordsEmittedSensor = createCounterSensor("records-emitted", "Kafka-confirmed records", "mqtt_source_kafka_confirmed_records_total", tags);
        droppedRecordsSensor = createCounterSensor("records-dropped", "MQTT frames intentionally dropped by configured drop rate", "mqtt_source_dropped_records_total", tags);

        recordLatencySumSensor = createCounterSensor("record-latency-sum", "Sum of MQTT receive to Kafka confirmation latency in seconds",
                "mqtt_source_record_latency_seconds_sum", tags);
        recordLatencyCountSensor = createCounterSensor("record-latency-count", "Count of Kafka-confirmed latency observations",
                "mqtt_source_record_latency_seconds_count", tags);
        recordLatencyBuckets = new ArrayList<>();
        for (double boundarySeconds : LATENCY_BUCKET_BOUNDARIES_SECONDS) {
            recordLatencyBuckets.add(createLatencyBucket(boundarySeconds, tags));
        }
        recordLatencyBuckets.add(createLatencyBucket(Double.POSITIVE_INFINITY, tags));
    }

    private LatencyBucket createLatencyBucket(double boundarySeconds, Map<String, String> taskTags) {
        Map<String, String> bucketTags = new LinkedHashMap<>(taskTags);
        String boundaryLabel = Double.isInfinite(boundarySeconds) ? "+Inf" : Double.toString(boundarySeconds);
        bucketTags.put("le", boundaryLabel);
        Sensor sensor = metrics.sensor("record-latency-bucket-" + boundaryLabel);
        sensor.add(metrics.metricName(
                "mqtt_source_record_latency_seconds_bucket",
                METRIC_GROUP,
                "Cumulative histogram bucket for MQTT receive to Kafka confirmation latency",
                bucketTags), new CumulativeSum());
        return new LatencyBucket(boundarySeconds, sensor);
    }

    private Sensor createCounterSensor(String sensorName, String description, String metricName,
            Map<String, String> tags) {
        Sensor sensor = metrics.sensor(sensorName);
        sensor.add(metrics.metricName(metricName, METRIC_GROUP, description, tags), new CumulativeSum());
        return sensor;
    }

    private void subscribeToTopic(boolean waitForCompletion) throws MqttException {
        String sharedSubscriptionTopic = "$share/" + sharedSubscriptionGroup + "/" + mqttTopic;
        if (waitForCompletion) {
            mqttClient.subscribe(sharedSubscriptionTopic, mqttQos).waitForCompletion();
            return;
        }

        mqttClient.subscribe(sharedSubscriptionTopic, mqttQos, null, new IMqttActionListener() {
            @Override
            public void onSuccess(IMqttToken token) {
                LOGGER.info("Task " + taskId + " resubscribed to shared MQTT topic " + sharedSubscriptionGroup);
            }

            @Override
            public void onFailure(IMqttToken token, Throwable exception) {
                LOGGER.log(Level.SEVERE, "Task " + taskId + " unable to resubscribe to shared MQTT topic", exception);
            }
        });
    }

    private void closeMqttClient() {
        if (mqttClient == null) {
            return;
        }

        try {
            if (mqttClient.isConnected()) {
                mqttClient.disconnect().waitForCompletion();
            }
            mqttClient.close();
        } catch (MqttException exception) {
            LOGGER.log(Level.WARNING, "Unable to cleanly close MQTT client", exception);
        } finally {
            mqttClient = null;
        }
    }

    private final class SourceMqttCallback implements MqttCallbackExtended {
        @Override
        public void connectionLost(Throwable cause) {
            if (!stopping) {
                LOGGER.log(Level.WARNING, "MQTT connection lost; automatic reconnect is enabled", cause);
            }
        }

        @Override
        public void messageArrived(String topic, MqttMessage message) {
            long sequenceNumber = nextSequenceNumber.getAndIncrement();
            long receiveTime = System.nanoTime();
            byte[] payload = message.getPayload().clone();
            SourceRecord record = new SourceRecord(
                    sourcePartition,
                    Map.of(SEQUENCE_OFFSET_KEY, sequenceNumber),
                    kafkaTopic,
                    Schema.BYTES_SCHEMA,
                    payload);

            try {
                bytesReceivedSensor.record(payload.length);
                recordsReceivedSensor.record();
                if (ThreadLocalRandom.current().nextDouble() < mqttDropRate) {
                    droppedRecordsSensor.record();
                    return;
                }

                recordTimings.put(sequenceNumber, new RecordTiming(receiveTime, payload.length));
                while (!stopping && !receivedRecords.offer(record, 250, TimeUnit.MILLISECONDS)) {
                    // Backpressure the MQTT callback while Kafka Connect catches up.
                }
                if (stopping) {
                    recordTimings.remove(sequenceNumber);
                }
            } catch (InterruptedException exception) {
                recordTimings.remove(sequenceNumber);
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void deliveryComplete(IMqttDeliveryToken token) {
            // This source client does not publish MQTT messages.
        }

        @Override
        public void connectComplete(boolean reconnect, String serverURI) {
            if (reconnect && !stopping) {
                try {
                    subscribeToTopic(false);
                } catch (MqttException exception) {
                    LOGGER.log(Level.SEVERE, "Unable to resubscribe after MQTT reconnect", exception);
                }
            }
        }
    }

    private record RecordTiming(long receiveTimeNanos, int payloadSize) {
    }

    private record LatencyBucket(double boundarySeconds, Sensor sensor) {
    }
}
