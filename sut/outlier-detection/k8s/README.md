# Kafka on Kubernetes

These manifests target Strimzi 1.3.1 and Kafka 4.3.2. Install the Strimzi
operator and its CRDs before applying them. The operator requires Kubernetes
1.32 or newer.

The cluster uses KRaft with one controller and one broker. This is suitable for
development and testing, but does not provide broker or controller redundancy.
Each node uses a 10 Gi persistent volume claim; ensure the cluster has a default
StorageClass or configure a supported StorageClass for the environment.

Apply the cluster first and wait until it is ready, then create the input and
output topics:

```bash
kubectl apply -f k8s/kafka-cluster.yaml
kubectl wait kafka/outlier-kafka --for=condition=Ready --timeout=10m
kubectl apply -f k8s/kafka-topics.yaml
```

The event input topic is `line`; the score output topic is `outlier-scores`.
Both are managed by Strimzi's Topic Operator and have one partition and one
replica. From pods in the same namespace, the plaintext bootstrap address is:

```text
outlier-kafka-kafka-bootstrap:9092
```

Use that address as `--kafka-bootstrap-servers` in the FlinkDeployment. The
pipeline publishes cumulative JSON score snapshots to `outlier-scores`.
