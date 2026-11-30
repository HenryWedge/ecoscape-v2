package org.thesis.flink.demo;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.ParameterTool;

/**
 * Reads matrix JSON from Kafka, counts 0s/1s per record, discards the result.
 * Config: CLI flag, else env var, else default (--brokers/KAFKA_BROKERS,
 * --topic/KAFKA_TOPIC, --group).
 */
public class Main {

    private static final String DEFAULT_BROKERS =
            "demo-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092";

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String brokers = param(params, "brokers", "KAFKA_BROKERS", DEFAULT_BROKERS);
        String topic = param(params, "topic", "KAFKA_TOPIC", "ml-input");

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(topic)
                .setGroupId(params.get("group", "flink-demo"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                .uid("kafka-source")
                .map(new MatrixCountFunction())
                .returns(Types.POJO(MlRecord.class))
                .name("parse-matrix").uid("parse-matrix")
                .sinkTo(new DiscardingSink<>())
                .name("discard-sink").uid("discard-sink");

        env.execute("flink-matrix-count");
    }

    private static String param(ParameterTool params, String flag, String envVar, String fallback) {
        return params.get(flag, System.getenv().getOrDefault(envVar, fallback));
    }

    /** Counters are reported as flink_..._operator_matrix_{zeros,ones,malformed_records}. */
    public static class MatrixCountFunction extends RichMapFunction<String, MlRecord> {

        private transient Counter zeros;
        private transient Counter ones;
        private transient Counter malformed;

        @Override
        public void open(OpenContext ctx) {
            var group = getRuntimeContext().getMetricGroup().addGroup("matrix");
            zeros = group.counter("zeros");
            ones = group.counter("ones");
            malformed = group.counter("malformed_records");
        }

        @Override
        public MlRecord map(String line) {
            MlRecord record = MlRecord.fromJson(line);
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
