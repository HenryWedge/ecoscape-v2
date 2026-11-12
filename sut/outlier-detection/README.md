# Conformance Checking Outlier Detection

A PyFlink pipeline uses PM4Py for process discovery and conformance checking. A
shared event stream feeds windowed process discovery and event-by-event conformance
checking. Events can come from a CSV file or Kafka.

## Input

### CSV file

CSV input has one event per row and the columns `case`, `activity`, and
`timestamp`. Timestamps should be ISO-8601. Events are globally sorted by
timestamp before processing; rows with equal timestamps retain their CSV order.

```csv
case,activity,timestamp
case-1,Register,2026-10-08T09:00:00Z
case-1,Review,2026-10-08T09:05:00Z
case-2,Register,2026-10-08T09:06:00Z
```

### Kafka

Use `--source kafka` to consume JSON messages. The `caseid`, `activity`, and
`timestamp` fields are required. Timestamps may be ISO-8601; timestamps without a
timezone are treated as UTC. Other message fields, such as `node`, `group`, and
`payload`, are ignored. Events are processed in the order consumed by Flink, not
sorted by timestamp.

The Kafka connector is not bundled with PyFlink. Download the Kafka connector JAR
compatible with the Flink 2.2.0 runtime and place it in this project's `lib/`
directory (create that directory if needed), or provide its location using
`--kafka-connector-jar`. The path must be accessible to the process submitting the
Flink job; Flink distributes the registered JAR to the job runtime.

For example, if the JAR is at `lib/flink-connector-kafka-<flink-compatible-version>.jar`:

```bash
python pipeline.py --source kafka \
  --kafka-bootstrap-servers localhost:9092 \
  --kafka-topic events \
  --kafka-group-id outlier-detection \
  --kafka-connector-jar lib/flink-connector-kafka-<flink-compatible-version>.jar \
  --kafka-output-topic outlier-scores \
  --checkpoint-dir file:///tmp/outlier-detection-checkpoints
```

The source starts from the earliest available offset for a new consumer group.
The global event sequence is held in Flink managed state and restored from
checkpoints.

## Process discovery

- Count events globally in independent tumbling windows of 200 events using
  Flink's count-window operator.
- Use the first complete discovery window as the learning phase. Its events are
  not scored; its model is applied to events starting with the next window.
- Apply lossy-counting filtering with `max_approx_error` (default `0.01`).
- Filter activity labels from each discovery window using their estimated
  frequencies before mining.
- Mine a process model from each completed window using the Heuristics Miner.
- Emit each model update with a version.

## Conformance checking

- Send events directly to conformance after the first discovery window, without
  waiting for the next discovery window to complete.
- Pin each case to the model version assigned to its first accepted event. Later
  model updates do not change that case's model.
- Buffer events in managed keyed state if the pinned model has not arrived yet.
  On every conformance event and event-time timer, scan the current shard's
  cases and score pending events in order whenever their pinned model is
  available.
- Assign cases deterministically to conformance shards so separate shards can
  process in parallel. Each conformance event registers an event-time timer just
  after its timestamp; the timer fires after the connected streams' watermark
  advances beyond it.
- Emit a cumulative JSON snapshot after every accepted event. Each snapshot
  contains the latest score for every case seen so far. For example:

  ```json
  {"scores":[{"case":"case-1","event":30,"score":0},{"case":"case-2","event":31,"score":3}]}
  ```

- Alignment uses unit cost for log and model moves and zero cost for synchronous
  moves.
- Cases have no completion event. Traces and model versions are retained in
  managed state for the duration of the job.
- Incomplete final discovery windows do not produce models, but their events
  still flow to conformance using the most recently assigned model version.
- The conformance side output assigns model versions based on each event's
  global sequence number and the fixed discovery window size.
- Model updates are timestamped at the final event of the discovery window that
  produced them. Event and model timestamps use epoch milliseconds so connected
  input watermarks can coordinate reevaluation.
- The cumulative score snapshot collector is globally keyed and processes
  snapshots serially.

## State and delivery

- Use Flink managed state with the HashMap state backend.
- Enable exactly-once checkpointing. Configure the checkpoint directory to a
  location accessible to the Flink runtime.
- Publish each cumulative score snapshot to the Kafka topic configured with
  `--kafka-output-topic` (default: `outlier-scores`). Messages are JSON objects
  containing the latest score for every case, for example:

  ```json
  {"scores":[{"case":"case-1","event":30,"score":0}]}
  ```

- The Kafka sink uses at-least-once delivery, so recovery may publish duplicate
  snapshots.

## Run

Install the dependencies in `requirements.txt`, then run:

```bash
python pipeline.py --input input.csv \
  --kafka-bootstrap-servers localhost:9092 \
  --kafka-connector-jar lib/flink-connector-kafka-<flink-compatible-version>.jar \
  --kafka-output-topic outlier-scores \
  --checkpoint-dir file:///tmp/outlier-detection-checkpoints
```

See [Kafka](#kafka) for Kafka source configuration and connector JAR setup.

Optional arguments include `--max-approx-error` (default `0.01`). The sample
`input.csv` has 58 events, so it does not complete a discovery window or produce
conformance scores. The pipeline targets `apache-flink==2.2.0` and configures the
HashMap state backend and checkpoint directory through Flink's `Configuration` API.
