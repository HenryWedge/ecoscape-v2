package org.thesis.flink.demo;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Reads matrices from Kafka, counts their 0/1 cells and writes the final matrix back to Kafka. */
public class Main {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String brokers = param(params, "brokers", "KAFKA_BROKERS",
                "demo-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092");
        String topic = param(params, "topic", "KAFKA_TOPIC", "ml-input");
        String outputTopic = param(params, "output-topic", "KAFKA_OUTPUT_TOPIC", "ml-output");
        int workIterations = Integer.parseInt(param(params, "work-iterations", "WORK_ITERATIONS", "0"));

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(topic)
                .setGroupId(params.get("group", "flink-demo"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // A null record (malformed input) is skipped by the sink.
        KafkaRecordSerializationSchema<MlRecord> serializer = (record, context, timestamp) ->
                record.result == null ? null : new ProducerRecord<>(outputTopic, record.result);
        KafkaSink<MlRecord> sink = KafkaSink.<MlRecord>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("compression.type", "lz4")
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                .uid("kafka-source")
                .map(new MatrixCountFunction(workIterations))
                .returns(Types.POJO(MlRecord.class))
                .name("parse-matrix").uid("parse-matrix")
                .sinkTo(sink)
                .name("kafka-sink").uid("kafka-sink");

        env.execute("flink-matrix-count");
    }

    private static String param(ParameterTool params, String flag, String envVar, String fallback) {
        return params.get(flag, System.getenv().getOrDefault(envVar, fallback));
    }

    /** Reports flink_..._operator_matrix_{zeros,ones,malformed_records,processing_ns,work_iterations}. */
    public static class MatrixCountFunction extends RichMapFunction<String, MlRecord> {

        private final int workIterations;
        private transient Counter zeros;
        private transient Counter ones;
        private transient Counter malformed;
        private transient Counter processingNs;

        public MatrixCountFunction(int workIterations) {
            this.workIterations = workIterations;
        }

        @Override
        public void open(OpenContext ctx) {
            var group = getRuntimeContext().getMetricGroup().addGroup("matrix");
            zeros = group.counter("zeros");
            ones = group.counter("ones");
            malformed = group.counter("malformed_records");
            processingNs = group.counter("processing_ns");
            group.gauge("work_iterations", (Gauge<Integer>) () -> workIterations);
        }

        @Override
        public MlRecord map(String line) {
            long start = System.nanoTime();
            MlRecord record = MlRecord.fromJson(line, workIterations);
            processingNs.inc(System.nanoTime() - start);
            if (record.parseError != 0) {
                malformed.inc();
            } else {
                zeros.inc(record.zeros);
                ones.inc(record.ones);
            }
            return record;
        }
    }
}
