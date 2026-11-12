"""PyFlink pipeline for process discovery and conformance scoring."""

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import math
import pickle
from pathlib import Path
from processmining.model_discovery import ModelDiscovery
from processmining.prefix_alignment import PrefixAlignmentRecalculator
from processmining.input import FileInput
from processmining.data_models import (
    CaseConformanceState,
    DiscoveredModel,
    DiscoveryWindow,
    ProcessEvent,
)

from pyflink.common import Configuration, Types, WatermarkStrategy, Duration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpointing_mode import CheckpointingMode
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.execution_mode import RuntimeExecutionMode
from pyflink.datastream.functions import (
    KeyedBroadcastProcessFunction,
    KeyedProcessFunction,
    ProcessFunction,
    WindowFunction,
)
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import (
    MapStateDescriptor,
    ValueStateDescriptor,
)

DISCOVERY_WINDOW_SIZE = 200
CONFORMANCE_SHARD_COUNT = 4
DEFAULT_MAX_APPROX_ERROR = 0.01
CONFORMANCE_EVENTS_OUTPUT_TAG = OutputTag(
    "conformance-events", Types.PICKLED_BYTE_ARRAY()
)
MODEL_UPDATE_OUTPUT_TAG = OutputTag(
    "model-updates", Types.PICKLED_BYTE_ARRAY()
)


def _get_case_shard(case):
    case_digest = hashlib.sha256(case.encode("utf-8")).digest()
    return int.from_bytes(case_digest[:4], byteorder="big") % CONFORMANCE_SHARD_COUNT


class CreateDirectlyFollowsWindowOperator(WindowFunction):
    def __init__(self, max_approx_error):
        self.max_approx_error = max_approx_error

    def apply(self, key, window, events):
        events = sorted(events, key=lambda event: event.sequence)
        filtered_events = self._filter_discovery_events(events, self.max_approx_error)
        directly_follows_data = None
        if filtered_events:
            directly_follows_data = ModelDiscovery().create_directly_follows_data(
                filtered_events
            )
        yield DiscoveryWindow(
            events=events,
            directly_follows_data=directly_follows_data,
        )

    def _filter_discovery_events(self, events, max_approx_error):
        width = math.ceil(1.0 / max_approx_error)
        counts = {}
        for event_number, event in enumerate(events, start=1):
            bucket = math.ceil(event_number / width)
            activity = event.activity
            if activity in counts:
                counts[activity][0] += 1
            else:
                counts[activity] = [1, bucket - 1]

            if event_number % width == 0:
                counts = {
                    name: counter
                    for name, counter in counts.items()
                    if counter[0] + counter[1] > bucket
                }
        final_bucket = math.ceil(len(events) / width)
        counts = {
            name: counter
            for name, counter in counts.items()
            if counter[0] + counter[1] > final_bucket
        }
        retained_activities = set(counts)
        return [event for event in events if event.activity in retained_activities]


class SplitDiscoveryAndConformanceEvents(ProcessFunction):
    def process_element(self, event_data, context):
        case, activity, timestamp, sequence = event_data
        discovery_event = ProcessEvent(
            case=case,
            activity=activity,
            timestamp=timestamp,
            sequence=sequence
        )
        yield discovery_event

        model_version = sequence // DISCOVERY_WINDOW_SIZE
        if model_version > 0:
            yield (
                CONFORMANCE_EVENTS_OUTPUT_TAG,
                ProcessEvent(
                    case=case,
                    activity=activity,
                    timestamp=timestamp,
                    sequence=sequence,
                    model_version=model_version,
                ),
            )


class ParseKafkaEvent(KeyedProcessFunction):
    def open(self, runtime_context):
        sequence_descriptor = ValueStateDescriptor("global-event-sequence", Types.LONG())
        self.sequence_state = runtime_context.get_state(sequence_descriptor)

    def process_element(self, message, context):
        event_data = json.loads(message)
        if not isinstance(event_data, dict):
            raise ValueError("Kafka message must be a JSON object")

        case = (event_data.get("caseid") or "").strip()
        activity = (event_data.get("activity") or "").strip()
        timestamp_text = (event_data.get("timestamp") or "").strip()
        if not case or not activity or not timestamp_text:
            raise ValueError("Kafka message must contain caseid, activity, and timestamp")

        timestamp = datetime.fromisoformat(timestamp_text.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        sequence = self.sequence_state.value()
        if sequence is None:
            sequence = 0
        self.sequence_state.update(sequence + 1)
        yield case, activity, timestamp, sequence


class DiscoverModelFromWindowOperator(KeyedProcessFunction):
    def _serialize_model(self, model):
        return base64.b64encode(pickle.dumps(model)).decode("ascii")

    def process_element(self, discovery_window, context):
        events = discovery_window.events
        directly_follows_data = discovery_window.directly_follows_data
        if directly_follows_data is None:
            return

        model = ModelDiscovery().discover_heuristics_miner(directly_follows_data)
        model_update = DiscoveredModel(
            version=events[-1].sequence // DISCOVERY_WINDOW_SIZE + 1,
            model=self._serialize_model(
                {
                    "net": model[0],
                    "initial_marking": model[1],
                    "final_marking": model[2],
                }
            ),
            timestamp=int(events[-1].timestamp.timestamp() * 1000),
        )
        yield MODEL_UPDATE_OUTPUT_TAG, model_update


class ConformanceOperator(KeyedBroadcastProcessFunction):
    def __init__(self, models_descriptor):
        self.models_descriptor = models_descriptor

    def open(self, runtime_context):
        case_states_descriptor = MapStateDescriptor(
            "shard-case-conformance-states",
            Types.STRING(),
            Types.PICKLED_BYTE_ARRAY(),
        )
        self.case_states = runtime_context.get_map_state(case_states_descriptor)
        self.logged_model_versions = set()

    def _log_model_structure(self, model_version, model):
        if model_version in self.logged_model_versions:
            return

        net = model["net"]
        transitions = []
        for transition in sorted(net.transitions, key=lambda item: item.name):
            input_places = sorted(
                (
                    f"{arc.source.name}:{arc.weight}"
                    for arc in transition.in_arcs
                )
            )
            output_places = sorted(
                (
                    f"{arc.target.name}:{arc.weight}"
                    for arc in transition.out_arcs
                )
            )
            transitions.append(
                {
                    "name": transition.name,
                    "label": transition.label,
                    "input_places": input_places,
                    "output_places": output_places,
                }
            )

        print(
            "Conformance model structure: "
            f"model_version={model_version}, "
            f"initial_marking={model['initial_marking']!r}, "
            f"final_marking={model['final_marking']!r}, "
            f"transitions={transitions!r}"
        )
        self.logged_model_versions.add(model_version)

    def _reprocess_pending_events(self, case_state, broadcast_models):
        if not hasattr(case_state, "processed_events"):
            case_state.processed_events = []

        scores = []
        remaining_events = []
        prefix_alignment_recalculator = PrefixAlignmentRecalculator()

        for event_index, event in enumerate(case_state.pending_events):
            event_model_version = event.model_version
            if event_model_version is None:
                remaining_events.append(event)
                continue

            encoded_event_model = broadcast_models.get(event_model_version)
            if encoded_event_model is None:
                remaining_events.extend(case_state.pending_events[event_index:])
                break

            event_model = pickle.loads(base64.b64decode(encoded_event_model))
            self._log_model_structure(event_model_version, event_model)
            activities = [
                processed_event.activity for processed_event in case_state.processed_events
            ]
            activities.append(event.activity)
            alignment = prefix_alignment_recalculator.calculate_alignment(
                activities, event_model
            )
            print(
                "Prefix alignment cost calculated: "
                f"case={event.case!r}, event={event.sequence}, "
                f"activity={event.activity!r}, "
                f"model_version={event_model_version}, "
                f"cost={alignment['cost']}, "
                f"log_path={alignment['log_path']!r}, "
                f"model_path={alignment['model_path']!r}"
            )
            case_state.processed_events.append(event)
            scores.append(
                json.dumps(
                    {
                        "case": event.case,
                        "event": event.sequence,
                        "score": alignment["cost"],
                    },
                    separators=(",", ":"),
                )
            )

        case_state.pending_events = remaining_events
        return scores

    def process_broadcast_element(self, model_update, context):
        context.get_broadcast_state(self.models_descriptor).put(
            model_update.version, model_update.model
        )

    def process_element(self, event, context):
        case_state = self.case_states.get(event.case)
        if case_state is None:
            if event.model_version is None:
                return
            case_state = CaseConformanceState(
                pending_events=[],
            )

        case_state.pending_events.append(event)
        self.case_states.put(event.case, case_state)

        broadcast_models = context.get_broadcast_state(self.models_descriptor)
        for case, pending_case_state in list(self.case_states.items()):
            if not pending_case_state.pending_events:
                continue

            for score in self._reprocess_pending_events(
                pending_case_state, broadcast_models
            ):
                yield score
            self.case_states.put(case, pending_case_state)

    def on_timer(self, timestamp, context):
        broadcast_models = context.get_broadcast_state(self.models_descriptor)
        for case, pending_case_state in list(self.case_states.items()):
            if not pending_case_state.pending_events:
                continue

            for score in self._reprocess_pending_events(
                pending_case_state, broadcast_models
            ):
                yield score
            self.case_states.put(case, pending_case_state)


class CollectLatestScoresOperator(KeyedProcessFunction):
    def open(self, runtime_context):
        descriptor = MapStateDescriptor(
            "latest-scores", Types.STRING(), Types.STRING()
        )
        self.latest_scores = runtime_context.get_map_state(descriptor)

    def process_element(self, score_json, context):
        score = json.loads(score_json)
        self.latest_scores.put(score["case"], score_json)

        scores = [
            json.loads(self.latest_scores.get(case))
            for case in sorted(self.latest_scores.keys())
        ]
        yield json.dumps({"scores": scores}, separators=(",", ":"))


def _get_configuration(checkpoint_dir):
    configuration = Configuration()
    configuration.set_string("state.backend.type", "hashmap")
    configuration.set_string("execution.checkpointing.dir", checkpoint_dir)
    return configuration

def _get_environment(configuration):
    environment = StreamExecutionEnvironment.get_execution_environment(configuration)
    environment.set_parallelism(1)
    environment.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    environment.enable_checkpointing(10_000, CheckpointingMode.EXACTLY_ONCE)
    return environment


def _get_kafka_source(bootstrap_servers, topic, group_id):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

def _get_kafka_sink(bootstrap_servers, topic):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp) -> int:
        return int(value[2].timestamp() * 1000)


class ModelUpdateTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, model_update, record_timestamp) -> int:
        return model_update.timestamp

def run_pipeline(
    input_path,
    checkpoint_dir,
    max_approx_error,
    source_type="kafka",
    kafka_bootstrap_servers="192.168.49.2:32090",
    kafka_topic="line",
    kafka_group_id="cc",
    kafka_output_topic="outlier-scores",
    kafka_connector_jar="flink-sql-connector-kafka-5.0.0-2.2.jar",
):
    configuration = _get_configuration(checkpoint_dir)
    environment = _get_environment(configuration)
    environment.add_jars(Path(kafka_connector_jar).resolve().as_uri())

    if source_type == "file":
        events = FileInput().read_ordered_events(input_path)
        event_data = [
            (event.case, event.activity, event.timestamp, event.sequence)
            for event in events
        ]
        event_stream = environment.from_collection(event_data)
    else:
        kafka_source = _get_kafka_source(
            kafka_bootstrap_servers, kafka_topic, kafka_group_id
        )
        event_stream = (
            environment.from_source(
                kafka_source,
                WatermarkStrategy.no_watermarks(),
                "kafka-event-source",
            )
            .key_by(lambda _message: "global", key_type=Types.STRING())
            .process(ParseKafkaEvent(), output_type=Types.PICKLED_BYTE_ARRAY())
            .set_parallelism(1)
        )

    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
        .with_timestamp_assigner(EventTimestampAssigner())
    )

    split_events = (
        event_stream
        .assign_timestamps_and_watermarks(watermark_strategy)
        .process(SplitDiscoveryAndConformanceEvents(),output_type=Types.PICKLED_BYTE_ARRAY())
    )

    discovery_results = (
        split_events
        .key_by(lambda _event: "global", key_type=Types.STRING())
        .count_window(DISCOVERY_WINDOW_SIZE)
        .apply(CreateDirectlyFollowsWindowOperator(max_approx_error), output_type=Types.PICKLED_BYTE_ARRAY())
        .key_by(lambda _window: "global", key_type=Types.STRING())
        .process(DiscoverModelFromWindowOperator(), output_type=Types.PICKLED_BYTE_ARRAY())
    )

    model_updates = (
        discovery_results.get_side_output(MODEL_UPDATE_OUTPUT_TAG)
        .assign_timestamps_and_watermarks(
            WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
            .with_timestamp_assigner(ModelUpdateTimestampAssigner())
        )
    )
    models_descriptor = MapStateDescriptor("discovered-models", Types.INT(), Types.STRING())

    (
        split_events.get_side_output(CONFORMANCE_EVENTS_OUTPUT_TAG)
        .key_by(
            lambda event: _get_case_shard(event.case),
            key_type=Types.INT(),
        )
        .connect(model_updates.broadcast(models_descriptor))
        .process(
            ConformanceOperator(models_descriptor),
            output_type=Types.STRING(),
        )
        .set_parallelism(CONFORMANCE_SHARD_COUNT)
        .key_by(lambda _score: "global", key_type=Types.STRING())
        .process(CollectLatestScoresOperator(), output_type=Types.STRING())
        .sink_to(_get_kafka_sink(kafka_bootstrap_servers, kafka_output_topic))
    )
    environment.execute("conformance-checking-outlier-detection")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="input.csv", help="Input CSV file")
    parser.add_argument(
        "--source", choices=("file", "kafka"), default="file", help="Input source"
    )
    parser.add_argument("--kafka-bootstrap-servers", help="Kafka bootstrap servers")
    parser.add_argument("--kafka-topic", help="Kafka topic")
    parser.add_argument("--kafka-group-id", help="Kafka consumer group ID")
    parser.add_argument(
        "--kafka-connector-jar",
        help="Path to the Kafka connector JAR compatible with the Flink runtime",
    )
    parser.add_argument(
        "--kafka-output-topic",
        default="outlier-scores",
        help="Kafka topic for cumulative score snapshots",
    )
    parser.add_argument(
        "--checkpoint-dir",
        default="file:///tmp/outlier-detection-checkpoints",
        help="Flink checkpoint storage URI accessible to the runtime",
    )
    parser.add_argument(
        "--max-approx-error",
        type=float,
        default=DEFAULT_MAX_APPROX_ERROR,
        help="Lossy-counting approximation error (default: 0.01)",
    )
    args = parser.parse_args()
    if not 0 < args.max_approx_error <= 1:
        parser.error("--max-approx-error must be greater than 0 and at most 1")
    if args.source == "file" and not Path(args.input).is_file():
        parser.error(f"input CSV does not exist: {args.input}")
    if args.source == "kafka":
        kafka_arguments = {
            "--kafka-bootstrap-servers": args.kafka_bootstrap_servers,
            "--kafka-topic": args.kafka_topic,
            "--kafka-group-id": args.kafka_group_id,
            "--kafka-connector-jar": args.kafka_connector_jar,
        }
        for argument, value in kafka_arguments.items():
            if not value:
                parser.error(f"{argument} is required when --source kafka")

    if not args.kafka_bootstrap_servers:
        parser.error("--kafka-bootstrap-servers is required for the Kafka sink")
    if not args.kafka_connector_jar:
        parser.error("--kafka-connector-jar is required for the Kafka sink")
    if not Path(args.kafka_connector_jar).is_file():
        parser.error(f"Kafka connector JAR does not exist: {args.kafka_connector_jar}")

    run_pipeline(
        args.input,
        args.checkpoint_dir,
        args.max_approx_error,
        source_type=args.source,
        kafka_bootstrap_servers=args.kafka_bootstrap_servers,
        kafka_topic=args.kafka_topic,
        kafka_group_id=args.kafka_group_id,
        kafka_output_topic=args.kafka_output_topic,
        kafka_connector_jar=args.kafka_connector_jar,
    )

if __name__ == "__main__":
    main()
