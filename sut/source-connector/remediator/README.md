# Remediator prototype

The prototype separates concerns into `Configuration`, `SloChecker`,
`ConfigUpdater`, and the `RemediationStrategy` implementations. `Remediator`
selects one strategy and coordinates evaluation, cooldown, and actions.
`BatchingStrategy` adjusts producer settings, `TaskScalingStrategy` adjusts
`KafkaConnector.spec.tasksMax`, and `DroppingStrategy` adjusts the connector's
MQTT frame drop rate. Each strategy contains its own Prometheus query and
configuration update decision.

Set `OPTIMIZATION_DIMENSION` to select exactly one strategy. The default is
`batching`; `tasks` enables task-count scaling; `dropping` enables frame
dropping. A controller instance changes only the selected dimension. Each
strategy queries Prometheus once per evaluation.

In `batching` mode, the prototype polls one Prometheus instant query and chooses
between two Kafka producer batching profiles based on a p95-latency limit:

- `latency`: `linger.ms=0`, `batch.size=16384`, compression `none`
- `resource`: `linger.ms=20`, `batch.size=65536`, compression `lz4`

When measured latency is above `MAXIMUM_LATENCY_MS`, the controller selects the
latency profile. Otherwise, it selects the resource profile. The resource
profile is a hypothesis for reducing producer overhead and must be benchmarked
for the actual image data and workload. This prototype measures only latency;
it does not directly measure CPU or memory.

In `tasks` mode, a latency SLO violation increases `KafkaConnector.spec.tasksMax`
by `TASKS_PER_ADJUSTMENT`, up to `MAX_TASKS`. It does not currently scale down
when latency recovers because no resource metrics or recovery policy is defined.
Set `MAX_TASKS` no higher than the number of partitions on the Kafka target topic.

In `dropping` mode, the controller increases the connector's `mqtt.drop.rate`
when the latency SLO is violated and decreases it when the SLO is met. The rate
is clamped between `MIN_DROP_RATE` and `MAX_DROP_RATE`. Dropping intentionally
loses frames to reduce Kafka load; use this mode only when that trade-off is
acceptable. The dropped counter measures intentional drops only, not QoS 0
messages lost before they reach the connector.

The controller uses the Kubernetes Python client to patch the Strimzi
`KafkaConnector` custom resource so the Strimzi operator can reconcile the
config. Updating connector configuration may restart tasks. This prototype
deliberately has no hysteresis, rollback, resource metrics, or task scale-down.
It evaluates one instant sample per interval, so use it only for
development experiments.

## Environment variables

Required:

- `PROMETHEUS_URL`: Prometheus base URL, for example
  `http://prometheus-operated.monitoring.svc:9090`.
- `PROMETHEUS_QUERY`: PromQL instant query returning exactly one scalar/vector
  value in **milliseconds**. `SloChecker` expects milliseconds. For connector
  receive-to-Kafka-confirmation p95, convert the histogram's seconds to
  milliseconds in the query:

  ```promql
  histogram_quantile(0.95, sum by (le) (rate(mqtt_source_record_latency_seconds_bucket{connector="mqtt-image-source"}[5m]))) * 1000
  ```
- `MAXIMUM_LATENCY_MS`: maximum acceptable p95 latency, in milliseconds.

Optional:

- `POLL_INTERVAL_SECONDS` (default `30`)
- `COOLDOWN_SECONDS` (default `180`)
- `DRY_RUN` (default `true`)
- `CONNECTOR_NAMESPACE` (default `kafka-benchmark`)
- `CONNECTOR_NAME` (default `mqtt-image-source`)
- `OPTIMIZATION_DIMENSION` (default `batching`; supported values: `batching`, `tasks`, `dropping`)
- `MIN_TASKS` (default `1`)
- `MAX_TASKS` (default `3`)
- `CURRENT_TASKS` (default value of `MIN_TASKS`; used as the starting count in dry-run mode)
- `TASKS_PER_ADJUSTMENT` (default `1`)
- `MIN_DROP_RATE` (default `0`)
- `MAX_DROP_RATE` (default `0.2`)
- `CURRENT_DROP_RATE` (default value of `MIN_DROP_RATE`)
- `DROP_RATE_PER_ADJUSTMENT` (default `0.01`)

The Kubernetes Python client uses the in-cluster ServiceAccount automatically
when running in Kubernetes. For local use it loads the current kubeconfig.

For example, run the image locally in dry-run mode:

```bash
docker build -t remediator:dev remediator
docker run --rm \
  -e PROMETHEUS_URL=http://host.docker.internal:9090 \
  -e PROMETHEUS_QUERY='your_p95_latency_query' \
  -e MAXIMUM_LATENCY_MS=250 \
  remediator:dev
```

The local example only logs decisions. To apply changes, run inside Kubernetes
with a ServiceAccount that can `get` and `patch` the named
`kafkaconnectors.kafka.strimzi.io` resource, and set `DRY_RUN=false`. For task
scaling, start with:

```bash
OPTIMIZATION_DIMENSION=tasks MIN_TASKS=1 CURRENT_TASKS=1 MAX_TASKS=3 \
  TASKS_PER_ADJUSTMENT=1 DRY_RUN=true
```

For a dropping-mode dry run:

```bash
OPTIMIZATION_DIMENSION=dropping MIN_DROP_RATE=0 MAX_DROP_RATE=0.2 \
  CURRENT_DROP_RATE=0 DROP_RATE_PER_ADJUSTMENT=0.01 DRY_RUN=true
```

## Kubernetes permissions

Grant the remediator only read and patch access to its connector resource. Bind
the Role to the remediator's ServiceAccount in the connector namespace. Do not
grant wildcard access to all resources or namespaces.
