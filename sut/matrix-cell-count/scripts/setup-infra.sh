#!/usr/bin/env bash
# setup-infra - install the tools and manifests of ./k8s into a Kubernetes cluster.
#
# This script lives in ./scripts; ./k8s and ./VERSION are in the repo root (one
# level up), so it resolves both relative to its own location and can be run
# from any directory.
#
# ./k8s holds every manifest of this setup. The script installs the tools (helm
# releases) those manifests need, then applies the manifests:
#
#   1. namespaces + kafka-config ConfigMaps   (k8s/00-namespaces.yaml, k8s/01-kafka-config.yaml)
#   2. cert-manager                           -> dependency: the Flink operator's admission webhook
#   3. Flink Kubernetes operator              (k8s/02-flink-operator-values.yaml)
#   4. Strimzi operator                       -> dependency: the kafka.strimzi.io CRDs (k8s/03)
#   5. Kafka cluster (KRaft)                  (k8s/03-kafka-cluster.yaml)
#   6. k6 operator + RBAC                     (k8s/04-k6-rbac.yaml)
#   7. Kafka queue-length recording rules     (k8s/05-kafka-recording-rules.yaml)
#
# The manifests in ./k8s are numbered in the order this script deploys them.
#
# Prometheus/Grafana is NOT installed here: the cluster already provides the
# monitoring stack, so only the recording rules (k8s/05) are applied. The
# monitoring.coreos.com CRDs therefore have to exist already; no
# kube-prometheus-stack values file is part of this setup.
#
# Only the manifests in ./k8s are applied: the test run (FlinkDeployment,
# loadgen/TestRun, ...) is not part of this setup.
#
# Every stage is idempotent, so the whole script can be re-run at any time.
# The versions come from ./VERSION (single source of truth), the manifests
# from ./k8s. Use REPO_ROOT / MANIFEST_DIR to point the script elsewhere.
#
# Usage:  ./scripts/setup-infra.sh [options]
#   --no-k6        skip the k6 operator (only the k6 loadgen needs it)
#   --context CTX  kubectl/helm context (default: the current one)
#   --dry-run      print the commands instead of running them
#   -h, --help     show this help
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="${REPO_ROOT:-$(cd "$SCRIPT_DIR/.." && pwd)}"
MANIFEST_DIR="${MANIFEST_DIR:-${DEPLOY_DIR:-$REPO_ROOT/k8s}}"

# --- helpers ---------------------------------------------------------------
log()  { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
info() { printf '    %s\n' "$*"; }
warn() { printf '\033[1;33mWARN:\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# --- options ---------------------------------------------------------------
KCTX=""
DRY_RUN=0
WITH_K6=1

while [ $# -gt 0 ]; do
  case "$1" in
    --no-k6)        WITH_K6=0 ;;
    --with-k6)      WITH_K6=1 ;;
    --context)      KCTX="${2:-}"; shift ;;
    --dry-run)      DRY_RUN=1 ;;
    -h|--help)      awk 'NR>1 && /^#/ {sub(/^# ?/,""); print; next} NR>1 {exit}' "$0"; exit 0 ;;
    *) die "unknown option: $1 (try --help)" ;;
  esac
  shift
done

# --- versions --------------------------------------------------------------
[ -f "$REPO_ROOT/VERSION" ] || die "VERSION not found in $REPO_ROOT"
# shellcheck disable=SC1091
source "$REPO_ROOT/VERSION"

# --- command wrappers ------------------------------------------------------
k() { if [ -n "$KCTX" ]; then kubectl --context "$KCTX" "$@"; else kubectl "$@"; fi; }
h() { if [ -n "$KCTX" ]; then helm --kube-context "$KCTX" "$@"; else helm "$@"; fi; }

# Print the command instead of running it.
run() {
  if [ "$DRY_RUN" = 1 ]; then
    printf '  \033[0;90m[dry-run]\033[0m %s\n' "$*"
    return 0
  fi
  "$@"
}

# --- preflight -------------------------------------------------------------
log "Preflight"
for bin in kubectl helm; do
  command -v "$bin" >/dev/null 2>&1 || die "'$bin' is not installed"
done
info "kubectl $(k version --client 2>/dev/null | head -1 | tr -s ' ')"
info "helm   $(h version --short 2>/dev/null)"
info "manifests: $MANIFEST_DIR"
[ -d "$MANIFEST_DIR" ] || die "manifest directory not found: $MANIFEST_DIR"
if ctx="$(k config current-context 2>/dev/null)" && [ -n "$ctx" ]; then
  info "context: ${KCTX:-$ctx}"
else
  [ "$DRY_RUN" = 1 ] || die "no kubectl context found (use --context CTX)"
  warn "no kubectl context found - the dry run only prints the commands"
fi

# ---------------------------------------------------------------------------
log "[1/7] Namespaces + kafka-config ConfigMaps"
run k apply -f "$MANIFEST_DIR/00-namespaces.yaml" -f "$MANIFEST_DIR/01-kafka-config.yaml"

# ---------------------------------------------------------------------------
log "[2/7] cert-manager ($CERT_MANAGER_VERSION)"
# cert-manager backs the Flink operator's admission webhook (the chart creates
# an Issuer + Certificate), so it has to be up before the operator is installed.
run k apply -f "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml"
run k wait --for=condition=Established crd/certificates.cert-manager.io --timeout=120s
run k -n cert-manager rollout status deploy/cert-manager-webhook --timeout=180s

# ---------------------------------------------------------------------------
log "[3/7] Flink Kubernetes operator ($FLINK_OPERATOR_VERSION)"
# Never re-apply the chart's 'flink' RBAC with kubectl: a second field manager
# on the same Role makes the next `helm upgrade` fail with a server-side-apply
# conflict.
run h repo add flink-operator-repo "https://downloads.apache.org/flink/flink-kubernetes-operator-${FLINK_OPERATOR_VERSION}/" || true
run h repo update flink-operator-repo
# The operator builds its metric reporters only at startup, and the chart does
# not roll the pod when the config ConfigMap changes, so restart it if the
# config actually changed (e.g. enabling the Prometheus reporter).
before="$(k -n flink get cm flink-operator-config -o jsonpath='{.metadata.resourceVersion}' 2>/dev/null || true)"
run h upgrade --install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  --namespace flink --create-namespace -f "$MANIFEST_DIR/02-flink-operator-values.yaml"
after="$(k -n flink get cm flink-operator-config -o jsonpath='{.metadata.resourceVersion}' 2>/dev/null || true)"
if [ "$before" != "$after" ]; then
  info "operator config changed - restarting the pod (the chart does not roll it)"
  run k -n flink rollout restart deploy/flink-kubernetes-operator
fi
run k -n flink rollout status deploy/flink-kubernetes-operator --timeout=180s

# ---------------------------------------------------------------------------
log "[4/7] Strimzi operator ($STRIMZI_VERSION)"
# Provides the kafka.strimzi.io CRDs that k8s/03 needs.
run h upgrade --install strimzi-cluster-operator oci://quay.io/strimzi-helm/strimzi-kafka-operator \
  --version "$STRIMZI_VERSION" --namespace kafka --create-namespace
run k -n kafka rollout status deploy/strimzi-cluster-operator --timeout=240s
run k wait --for=condition=Established crd/kafkas.kafka.strimzi.io --timeout=120s

# ---------------------------------------------------------------------------
log "[5/7] Kafka cluster (Kafka $KAFKA_VERSION)"
# KafkaNodePool + Kafka (the Strimzi Kafka Exporter is enabled, it is the
# source of the queue-length metrics).
run k apply -f "$MANIFEST_DIR/03-kafka-cluster.yaml"
run k -n kafka wait kafka/demo-kafka --for=condition=Ready --timeout=300s

# ---------------------------------------------------------------------------
if [ "$WITH_K6" = 1 ]; then
  log "[6/7] k6 operator ($K6_VERSION)"
  # The chart's own manager ServiceAccount is 'k6-operator-controller'; the
  # k8s/04 ServiceAccount 'k6-operator' is the one the TestRun runners use.
  run h repo add grafana https://grafana.github.io/helm-charts || true
  run h repo update grafana
  run h upgrade --install k6-operator grafana/k6-operator \
    --version "$K6_VERSION" --namespace kafka --create-namespace \
    --set namespace.create=false --wait --timeout 10m
  run k wait --for=condition=Established crd/testruns.k6.io --timeout=120s
  run k apply -f "$MANIFEST_DIR/04-k6-rbac.yaml"
else
  log "[6/7] k6 operator - skipped (--no-k6)"
fi

# ---------------------------------------------------------------------------
log "[7/7] Kafka queue-length recording rules"
# The PrometheusRule needs the monitoring.coreos.com CRDs; they are expected to
# come from the monitoring stack that already runs in the cluster.
if [ "$DRY_RUN" != 1 ] && ! k get crd prometheusrules.monitoring.coreos.com >/dev/null 2>&1; then
  die "the monitoring.coreos.com CRDs are missing - the cluster is expected to provide the monitoring stack"
fi
run k apply -f "$MANIFEST_DIR/05-kafka-recording-rules.yaml"

# ---------------------------------------------------------------------------
cat <<TXT

Infra ready.
  tools:      cert-manager, Flink Kubernetes operator, Strimzi + Kafka
              (demo-kafka)$([ "$WITH_K6" = 1 ] && printf ', k6 operator')
  manifests:  $MANIFEST_DIR
  excluded:   kube-prometheus-stack (provided by the cluster), the test run
              (FlinkDeployment, loadgen/TestRun, images)

Next: deploy the application (FlinkDeployment, loadgen) and start it.
TXT
