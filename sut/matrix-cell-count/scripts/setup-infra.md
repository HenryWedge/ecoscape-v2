# setup-infra.sh

Installs the helm releases and `k8s/` manifests of the **standalone** setup —
the alternative to running the outer `ecoscape-operator` release. Every stage
is idempotent, so re-running upgrades in place. Versions come from `VERSION`.

```bash
./scripts/setup-infra.sh                      # all 7 stages
./scripts/setup-infra.sh --no-k6              # skip the k6 operator
./scripts/setup-infra.sh --context kind-kind
./scripts/setup-infra.sh --dry-run            # print commands only
```

Needs `kubectl` and `helm` 3+, cluster write access, and a monitoring stack
providing the `monitoring.coreos.com` CRDs. `REPO_ROOT` / `MANIFEST_DIR` point
at another checkout.

## Stages

| # | What | Where | Note |
|---|---|---|---|
| 1 | Namespaces + `kafka-config` (`k8s/00`, `k8s/01`) | `system`, `flink`, `kafka` | One ConfigMap copy per namespace; `configMapKeyRef` is namespace-local. |
| 2 | cert-manager | `cert-manager` | Dependency of the Flink operator's admission webhook. |
| 3 | Flink Kubernetes operator (`k8s/02` values) | `flink` | 30 s reconcile, Prometheus reporter on `:9249`. Rolled only when its config ConfigMap changed, which the chart does not do. |
| 4 | Strimzi operator | `kafka` | Provides the `kafka.strimzi.io` CRDs for stage 5. |
| 5 | Kafka, KRaft single node (`k8s/03`) | `kafka` | Kafka Exporter enabled — the source of the queue-length metrics. |
| 6 | k6 operator + RBAC (`k8s/04`) | `kafka` | The chart's manager SA is `k6-operator-controller`; `k6-operator` is the one the runners use. |
| 7 | Queue-length recording rules (`k8s/05`) | `kafka` | Turns `kafka_consumergroup_lag` into `kafka_queue_length`. |

## Not installed

kube-prometheus-stack (assumed present), the `ml-input`/`ml-output` topics, the PodMonitors,
the Grafana dashboard (imported by the sidecar from any ConfigMap labelled
`grafana_dashboard=1`), and the test run itself — no image build, no SUT, no
loadgen. Those are deployed by the ecoscape operator from `ecoscape/`.

## Teardown

`./scripts/teardown.sh` removes the same releases, namespaces, CRDs and
manifests. It also deletes the `system` namespace and the
`monitoring.coreos.com` CRDs, which belong to the cluster's monitoring stack —
on a shared cluster pass `--keep-crds` and keep `system`.

> `helm/ecoscape-infra/` is the counterpart for a cluster that already runs
> `ecoscape-operator`: it adds only the SUT-specific objects. Use this script
> **or** that chart, not both.
