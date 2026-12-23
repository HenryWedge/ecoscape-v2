# ecoscape-infra

The `matrix-cell-count` pieces the outer `ecoscape-operator` release does not
provide. That release (in `ecoscape-system`) brings cert-manager, the
Flink/Strimzi/k6/KEDA operators, the `kafka/kafka` cluster and the monitoring
stack; the `Topology` reconciler creates the `<topology>-<zone>` namespaces.
This chart creates **no namespace** and only adds:

| Object | Namespace | Why it is not in the operator |
|---|---|---|
| `ServiceAccount`/`Role`/`RoleBinding` `flink` | cloud zone | The Flink operator chart creates its job RBAC only in its own namespace. |
| `ConfigMap` `kafka-config` (one per zone) | cloud, edge | `configMapKeyRef` resolves only in the pod's own namespace. |
| `ServiceAccount` `k6-operator` + ClusterRole/Binding | edge zone | The k6 operator ships manager RBAC, not TestRun runner RBAC. |
| `PrometheusRule` `kafka-queue-length` | `kafka` | The operator installs the monitoring stack, not the SUT's recording rules. |
| `ClusterRole`/`Binding` `ecoscape-operator-sut-manifests` | cluster | The operator's own ClusterRole covers neither `keda.sh`, `flink.apache.org` nor `k6.io`, so it cannot create the SUT/load manifests. |

Both SUT backends use these: `flink-demo` via `ecoscape-flink/cm-sut.yaml` and
`python-demo` via `ecoscape-keda/cm-sut.yaml`. The KEDA backend needs no RBAC —
its pods make no API calls — so it only consumes `kafka-config`.

## Install

The release namespace only stores the release; objects go to the namespaces
above.

```bash
helm install ecoscape-infra ./helm/ecoscape-infra --namespace default
helm uninstall ecoscape-infra --namespace default
```

Prerequisites, all from the outer tooling: the `ecoscape-operator` release, the
`kafka/kafka` cluster, the applied `Topology` and its zone namespaces, and the
`monitoring.coreos.com` CRDs with a Prometheus whose `ruleSelector` matches
`release: ecoscape-operator`.

```bash
kubectl -n matrix-cell-count-two-zone-cloud get sa,role,rolebinding,configmap
kubectl -n matrix-cell-count-two-zone-edge get sa,configmap
kubectl -n kafka get prometheusrule kafka-queue-length --show-labels
```

## Values

| Value | Default |
|---|---|
| `namespaces.cloud.name` | `matrix-cell-count-two-zone-cloud` |
| `namespaces.edge.name` | `matrix-cell-count-two-zone-edge` |
| `namespaces.kafka.name` | `kafka` |
| `flink.jobServiceAccount.create` / `.name` | `true` / `flink` |
| `flink.jobRbac.create` / `.roleName` / `.roleBindingName` | `true` / `flink` / `flink-role-binding` |
| `kafka.config.create` / `.name` | `true` / `kafka-config` |
| `kafka.config.bootstrapServers` | `kafka-kafka-bootstrap.kafka.svc.cluster.local:9092` |
| `kafka.config.topic` | `ml-input` |
| `kafka.config.outputTopic` | `ml-output` |
| `kafka.config.flinkGroup` / `.pythonGroup` | `flink-demo` / `python-demo` |
| `k6.rbac.create` / `.serviceAccount` | `true` / `k6-operator` |
| `operatorRbac.create` / `.clusterRoleName` | `true` / `ecoscape-operator-sut-manifests` |
| `operatorRbac.serviceAccount` / `.namespace` | `ecoscape-operator-controller-manager` / `ecoscape-system` |
| `prometheus.recordingRules.create` / `.name` / `.interval` | `true` / `kafka-queue-length` / `15s` |
| `prometheus.recordingRules.labels` | `release: ecoscape-operator` |

The two consumer groups must differ, or the backends would split one topic's
partitions instead of each processing all of it. `pythonGroup` is repeated
literally in the `ScaledObject` trigger, which cannot resolve a
`configMapKeyRef` — keep the two in step.

`operatorRbac.serviceAccount` assumes the parent sets
`fullnameOverride: ecoscape-operator`; otherwise the name is
`<release>-ecoscape-operator-controller-manager`.

```bash
# no monitoring CRDs in the cluster
helm install ecoscape-infra ./helm/ecoscape-infra -n default \
  --set prometheus.recordingRules.create=false

# another Topology name
helm install ecoscape-infra ./helm/ecoscape-infra -n default \
  --set namespaces.cloud.name=my-topology-cloud \
  --set namespaces.edge.name=my-topology-edge
```

## Relation to `k8s/` and `scripts/setup-infra.sh`

The chart covers the SUT-specific subset of `k8s/`: `01-kafka-config`,
`04-k6-rbac` and `05-kafka-recording-rules`. The rest comes from the outer
release — namespaces from the Topology, the Flink operator config from
`ecoscape-operator`, Kafka from its `infraKafka`.

`scripts/setup-infra.sh` installs the full standalone stack and is an
alternative to the outer release, not a prerequisite for this chart.
