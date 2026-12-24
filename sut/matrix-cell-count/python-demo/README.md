# python-demo — the KEDA backend of the matrix-cell-count SUT

Same job as `flink-demo` (count the 0/1 cells of each matrix message from
`ml-input`, write the final matrix to `ml-output`), scaled by KEDA instead of the Flink job
autoscaler. `main.py` ports `Main.java`, `record.py` ports `MlRecord.java`.

| | `flink-demo` | `python-demo` |
|---|---|---|
| Parallelism unit | TaskManager slot | pod |
| Scaled by | Flink job autoscaler | KEDA → HPA |
| Rescale | adaptive scheduler, in place | pod add/remove + rebalance |
| Offsets | checkpoint, 10 s | auto-commit, 5 s |
| Result writes | `KafkaSink`, at-least-once, flushed per checkpoint | `Producer`, flushed per batch before storing offsets |
| Group | `flink-demo` | `python-demo` |

Run one backend at a time: both consume the same topic, and the Kafka Exporter
aggregates lag per consumer group.

## Build and deploy

```bash
./scripts/build-and-push.sh                    # flink-demo, python-demo, k6
helm install ecoscape-infra ./helm/ecoscape-infra -n default
kubectl apply -f ecoscape-keda/               # topology, chaosphase, cm-*, experiment
```

For testing and debugging without an Experiment (no chaos, no measurement),
`./scripts/standalone.sh up keda` deploys the same manifests directly and
`./scripts/standalone.sh down` removes them; see `--Help`.

Bump `IMAGE_TAG` in `VERSION` *and* the `image:` in `ecoscape-keda/cm-sut.yaml`
together; `imagePullPolicy: IfNotPresent` otherwise keeps the cached image.

The parent `ecoscape-operator` release must be installed with
`kedaOperator.enabled=true`, `flink.enabled=true`, `k6operatorEnabled=true`,
`strimzi.enabled=true`, `infraKafka.enabled=true`, `cert-manager.enabled=true`
— all default to `false`. Two further settings are **not** optional:

```yaml
kedaOperator:
  enabled: true
  prometheus:
    operator:
      enabled: true      # default false; without it every keda_* panel is empty
```

The parent chart's ClusterRole does not cover `keda.sh`, `flink.apache.org` or
`k6.io`, so the operator cannot create a `ScaledObject`, `FlinkDeployment` or
`TestRun` from a SUT ConfigMap. `ecoscape-infra` adds that binding
(`operatorRbac.*`), assuming the parent's `fullnameOverride: ecoscape-operator`.

The operator applies the manifest sets in the fixed order `sut → infra →
monitor → load` but iterates the keys **within** a set in random order (Go map
iteration). The k6 script ConfigMap therefore lives in `cm-infra.yaml` rather
than next to the TestRun it belongs to, which is the only hard ordering
dependency here.

## Configuration

Environment only, supplied by the Deployment in `ecoscape-keda/cm-sut.yaml`.

| Variable | Default | Notes |
|---|---|---|
| `KAFKA_BROKERS` | `demo-kafka-…:9092` | from `kafka-config` |
| `KAFKA_TOPIC` | `ml-input` | from `kafka-config` |
| `KAFKA_OUTPUT_TOPIC` | `ml-output` | from `kafka-config`; see [Results](#results) |
| `KAFKA_GROUP` | `python-demo` | must match the ScaledObject trigger |
| `KAFKA_COMMIT_INTERVAL_MS` | `5000` | bounds how stale KEDA's lag can be |
| `KAFKA_SESSION_TIMEOUT_MS` | `45000` | how long a dead pod keeps its partitions |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `300000` | liveness bound on the consume loop |
| `CONSUME_BATCH_SIZE` | `500` | messages per `consume()` |
| `CONSUME_POLL_TIMEOUT_SECONDS` | `1.0` | also bounds shutdown latency |
| `WORK_ITERATIONS` | `0` | Game of Life generations per record; see [Work per record](#work-per-record) |
| `METRICS_PORT` | `9249` | same port as the Flink job |
| `LOG_LEVEL` | `INFO` | |

Non-obvious client settings, all in `CONSUMER_CONFIG`:

- `enable.auto.commit=true` — commits create the group offsets that the Kafka
  Exporter and the KEDA scaler both read; without them lag is undefined.
- `enable.auto.offset.store=false` — store after counting, not on delivery.
- `auto.offset.reset=earliest` — must match the trigger's `offsetResetPolicy`.
- `partition.assignment.strategy=cooperative-sticky` — the eager default stops
  every consumer on every scaling event, which would look like chaos damage.
- `group.protocol=classic` — pinned; the default is becoming KIP-848, which
  ignores the strategy above.

## Metrics

Native names on `:9249/metrics`, not `flink_*`: there are no operators or
subtasks here, so those names would imply a structure that does not exist.

| Metric | Type | Meaning |
|---|---|---|
| `matrix_records_total` | counter | records consumed and processed |
| `matrix_zeros_total` | counter | cells equal to 0 |
| `matrix_ones_total` | counter | cells equal to 1 |
| `matrix_malformed_records_total` | counter | records that failed to parse |
| `matrix_results_total` | counter | results acknowledged by `ml-output` |
| `matrix_processing_seconds_total` | counter | time spent parsing, simulating and serialising |
| `matrix_work_iterations` | gauge | `WORK_ITERATIONS` of this pod |
| `matrix_consumer_assigned_partitions` | gauge | partitions on this pod |
| `matrix_consumer_rebalances_total` | counter | rebalances seen by this pod |
| `matrix_consumer_uptime_seconds` | gauge | seconds since this pod joined |

### Dashboard mapping

`grafana-dashboard-keda.json` mirrors `grafana-dashboard.json` row for row. The
Kafka-queue and `k6_*` rows are identical in both — measured outside the SUT,
they are the strict apples-to-apples part of the comparison.

| Flink | Python + KEDA | |
|---|---|---|
| `..._numRecordsIn/OutPerSecond` | `sum(rate(matrix_records_total[1m]))` | exact; the pipeline does not filter, so every stage sees the same count |
| `..._numRecordsIn/Out` | `sum(increase(matrix_records_total[$__interval]))` | exact; both sides use per-step `increase()` plus Grafana's cumulative transformation |
| `..._matrix_zeros` / `_ones` | `matrix_zeros_total` / `matrix_ones_total` | exact |
| `..._matrix_malformed_records` | `matrix_malformed_records_total` | exact (never charted by Flink) |
| `kafka-sink` `numRecordsOut` | `matrix_results_total` | close: Flink counts on send, Python on acknowledgement |
| `..._matrix_processing_ns` | `matrix_processing_seconds_total` | exact, in ns vs s |
| `..._matrix_work_iterations` | `matrix_work_iterations` | exact |
| `busyTimeMsPerSecond` / 1000 | CPU usage / CPU request | analogue: what each autoscaler scales on |
| `AutoScaler_errors` | `keda_scaler_detail_errors_total` | close |
| `AutoScaler_*_LAG_Current` | `keda_scaler_metrics_value` | close |
| `AutoScaler_*_PARALLELISM_Current` | `kube_horizontalpodautoscaler_status_{current,desired}_replicas` | analogue: replicas, not parallelism |
| `AutoScaler_scalings` | `changes(..._desired_replicas[$__range])` | analogue: KEDA has no scaling counter; Flink counts since operator start, KEDA over the selected range |
| `TaskManagers up` | `count(count by (pod) (matrix_records_total))` | analogue: pods |
| `flink_jobmanager_job_uptime` | `matrix_consumer_uptime_seconds` | weak: per pod, so it tracks the oldest replica |
| — | `matrix_consumer_assigned_partitions` | KEDA-only: partition balance |
| — | `matrix_consumer_rebalances_total` | KEDA-only: cost of each scaling event |
| — | `keda_scaled_object_paused` | KEDA-only: scaling suspended |

Two external sources must exist in the cluster:

- `keda_*` — needs `prometheus.operator.enabled=true` on the KEDA release
  (default `false`). It gates both the metrics flag and the container port
  named `metrics`, so without it the PodMonitor yields no targets and the
  panels stay silently empty.
- `kube_horizontalpodautoscaler_*`, `kube_deployment_*` — kube-state-metrics.
  Without it, current replicas can fall back to
  `count(count by (pod) (matrix_records_total))`, but desired replicas — the
  more interesting half — is unavailable.

## Two pitfalls

**Counters are per pod and vanish on scale-down.** Apply `rate()`/`increase()`
per series *before* summing; they are counter-reset aware, a plain sum is not.

```promql
sum(matrix_zeros_total)            # WRONG: steps down on every scale-down
sum(rate(matrix_zeros_total[1m]))  # RIGHT
```

Flink shows the same artefact whenever the adaptive scheduler rescales (task
counters restart), so both dashboards draw cumulative panels as per-step
`increase()` summed by Grafana's cumulative transformation; a running
`increase(...[$__range])` would plot a sliding window, not a total.
Relatedly, a pod scraped fewer than twice contributes nothing to `rate()` — a
reason not to shorten the 300 s scale-down window against the 10 s scrape
interval.

**The two SLOs may not measure the same thing.** `experiment-keda.yaml` scores
a single aggregate; `experiment.yaml` scores the bare
`flink_taskmanager_job_task_operator_numRecordsInPerSecond`, which returns one
series per operator and subtask. Wrapping the Flink query in `sum(...)` with
the sink `operator_name` filter would make them equivalent. Left untouched so
existing Flink results stay reproducible — decide before the final run.

## Counting semantics

`from_json` mirrors `MlRecord.fromJson`: a missing or non-array `matrix` and
any exception are parse errors, cells that are neither 0 nor 1 are counted as
neither, and failures are never logged (they would flood the logs at load-test
rates) — only counted.

Known divergence, unreachable with the generated payloads: Jackson's `asInt()`
truncates, so `0.5` counts as a zero in Flink but as neither here.

## Work per record

Counting alone is cheap enough that parsing JSON dominates and the job is
barely CPU-bound, so a CPU-stress fault hardly hurts it. `WORK_ITERATIONS`
(Flink: env var or `--work-iterations`) adds a tunable, deterministic CPU
cost. Each matrix becomes a Game of Life board (1 = alive, any other value =
dead, toroidal edges) and is advanced that many generations before the 0/1
cells are counted. Cost grows linearly with the value; `0` keeps the plain
counting above.

Both backends give identical counts for every `WORK_ITERATIONS > 0`. With
it enabled, a ragged matrix is a parse error, and the string `"1"` is alive
for Jackson's `asInt()` but dead here (neither is reachable with the
generated payloads).

The two runtimes do not cost the same per generation, so calibrate each
backend separately against its CPU limit rather than reusing one value.
Single-core reference for a 50x50 matrix (dev sandbox, not the cluster):

Parsing, simulating and serialising the result, without Kafka I/O:

| `WORK_ITERATIONS` | Java µs/rec | Python µs/rec |
|---|---|---|
| 0 | 58 | 54 |
| 10 | 178 | 321 |
| 50 | 632 | 1345 |

The manifests are calibrated for the k6 load of 2000 msg/s of 20x20 matrices
(single-core, dev sandbox):

| | CPU | `WORK_ITERATIONS` | µs/rec | load per unit at 2 units |
|---|---|---|---|---|
| Flink TaskManager | 1000m | 800 | ~890 | ~0.9 busy |
| python-demo pod | 500m | 18 | ~455 | ~90% CPU |

Both start above their 0.6 target and must scale up to 3 units (~0.6) during
an experiment: Flink via `job.autoscaler.utilization.max` 0.8, KEDA via a CPU
trigger at 60% (needs metrics-server; requests equal limits so 60% means 0.6
of the pod). The lag trigger (20000 per pod) stays for backlogs. Check the
real values on the cluster before the final runs.

### Experiment timeline

Both experiments use the same durations. Approximate times after deploy:

| t | Event |
|---|---|
| 0 | SUT, monitor and load applied |
| ~60 s | Flink job RUNNING; autoscaler stabilizes 30 s, then fills a 1 min window |
| ~120 s | k6 starts (`startTime: 90s` plus operator overhead) at 2000 msg/s |
| ~180 s | Both scale 2 → 3 (Flink utilization > 0.8, KEDA CPU > 60%) |
| ~300 s | Flink armed again after its rescale (30 s + 1 min); KEDA armed after 30 s |
| ~360 s | Pre-chaos measurement ends, chaos starts (topology 20 s + load 240 s + chaos delay 90 s) |
| ~660 s | Chaos measurement ends; k6 runs 12 min, until ~840 s |

Flink's sampling relies on `kubernetes.operator.reconcile.interval: 15 s` in
the ecoscape-operator chart; KEDA's `pollingInterval` matches it.

## Results

Each parsed record yields one message on `ml-output` (`kafka-config` key
`output-topic`, created by `02-kafka-output-topic.yaml` in `cm-sut.yaml`):

```json
{"seq": 123, "timestamp_ms": 1766400000000, "matrix": [[0,1,...], ...]}
```

`seq` and `timestamp_ms` are copied from the input (`null` if absent); the
matrix is the board after `WORK_ITERATIONS` generations, or the unchanged
input matrix at `0`. Both backends write byte-identical JSON for the same
input and setting, unkeyed and lz4-compressed. Malformed records produce no
result.

Delivery is at-least-once in both: Flink flushes the `KafkaSink` on every
checkpoint before the source commits its offsets; the Python job flushes the
producer after each batch and only then stores the batch's offsets, exiting
if a delivery failed. A restart can therefore write a result twice, never
lose one.

The topic keeps results for 10 minutes (`retention.ms`), as nothing consumes
them during a run and the broker's storage is ephemeral.
