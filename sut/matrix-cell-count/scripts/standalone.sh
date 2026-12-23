#!/usr/bin/env bash
# standalone - deploy a matrix-cell-count backend (flink or keda) with its load
# and monitoring, without an ecoscape Experiment. For testing and debugging:
# no topology activation, no chaos phase, no measurement, no automatic cleanup.
#
# The manifests are not duplicated: they are extracted from the same
# ConfigMaps the Experiment uses (ecoscape-<backend>/cm-{sut,monitor,load}.yaml),
# so a change there applies to both modes.
#
# Assumes the cluster state after `helm install` of the ecoscape-operator chart
# and of helm/ecoscape-infra (zone namespaces, kafka-config, Flink/k6 RBAC).
#
# Usage:  ./scripts/standalone.sh [--context CTX] <command> [args]
#   up <flink|keda> [--no-load]  deploy SUT + monitor, wait until the SUT
#                                is ready, then start the k6 load
#   load <flink|keda>            (re)start the k6 TestRun
#   down [--load-only]           delete everything of both backends, or with
#                                --load-only just the k6 load (SUT keeps running)
#   status                       show the deployed objects
#   render <flink|keda> [SET]    print the manifests (SET: sut, monitor, load)
SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

# Fixed by the manifests in ecoscape-*/cm-*.yaml and by the Topology.
CLOUD_NS=matrix-cell-count-two-zone-cloud
EDGE_NS=matrix-cell-count-two-zone-edge
KAFKA_NS=kafka

usage() { awk 'NR>1 && /^#/ {sub(/^# ?/,""); print; next} NR>1 {exit}' "$SELF"; exit "${1:-0}"; }

KCTX=""
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --context) KCTX="${2:-}"; shift ;;
    -h|--help) usage ;;
    *) ARGS+=("$1") ;;
  esac
  shift
done
set -- "${ARGS[@]+"${ARGS[@]}"}"

k() { if [ -n "$KCTX" ]; then kubectl --context "$KCTX" "$@"; else kubectl "$@"; fi; }

backend_arg() {
  case "${1:-}" in
    flink|keda) ;;
    *) die "expected backend 'flink' or 'keda', got '${1:-}' (try --help)" ;;
  esac
}

# manifests BACKEND SET - the manifests embedded in ecoscape-BACKEND/cm-SET.yaml
# as one multi-document stream. Go templates range over a map in sorted key
# order, so the 01-, 02-, ... prefixes define the apply order.
manifests() {
  k create --dry-run=client -f "ecoscape-$1/cm-$2.yaml" \
    -o go-template='{{range .data}}---{{"\n"}}{{.}}{{"\n"}}{{end}}'
}

preflight() {
  local backend=$1 ns other running
  command -v kubectl >/dev/null 2>&1 || die "'kubectl' is not installed"

  for ns in "$CLOUD_NS" "$EDGE_NS"; do
    k get namespace "$ns" >/dev/null 2>&1 || die "namespace $ns is missing. The Topology creates it (also while inactive):
  kubectl apply -f ecoscape-$backend/topology.yaml
then install helm/ecoscape-infra, which places kafka-config and RBAC into it."
    k -n "$ns" get configmap kafka-config >/dev/null 2>&1 \
      || die "configmap $ns/kafka-config is missing - install helm/ecoscape-infra"
  done
  k -n "$KAFKA_NS" get kafka kafka >/dev/null 2>&1 \
    || die "Kafka cluster $KAFKA_NS/kafka is missing - see infraKafka in the ecoscape-operator values"
  k get crd testruns.k6.io >/dev/null 2>&1 || die "k6 operator missing (k6operatorEnabled)"

  case "$backend" in
    flink)
      k get crd flinkdeployments.flink.apache.org >/dev/null 2>&1 || die "Flink operator missing (flink.enabled)"
      k -n "$CLOUD_NS" get serviceaccount flink >/dev/null 2>&1 \
        || die "serviceaccount $CLOUD_NS/flink is missing - install helm/ecoscape-infra"
      other="$(k -n "$CLOUD_NS" get deployment demo-pipeline-python -o name 2>/dev/null || true)" ;;
    keda)
      k get crd scaledobjects.keda.sh >/dev/null 2>&1 || die "KEDA missing (kedaOperator.enabled)"
      other="$(k -n "$CLOUD_NS" get flinkdeployment demo-pipeline -o name 2>/dev/null || true)" ;;
  esac
  # Both backends consume the same topic; two at once would split the load.
  [ -z "$other" ] || die "the other backend is deployed ($other) - run './scripts/standalone.sh down' first"

  # An Experiment deploys and cleans up the very same objects.
  running="$(k get experiments.ecoscape.cau-se.de -A \
    -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.namespace}/{.metadata.name} {end}' 2>/dev/null || true)"
  [ -z "$running" ] || die "Experiment running ($running) - it manages the same objects"
}

wait_ready() {
  log "Waiting for the topics"
  k -n "$KAFKA_NS" wait kafkatopic/ml-input kafkatopic/ml-output --for=condition=Ready --timeout=120s
  case "$1" in
    flink)
      log "Waiting for the Flink job to reach RUNNING"
      k -n "$CLOUD_NS" wait flinkdeployment/demo-pipeline \
        --for=jsonpath='{.status.jobStatus.state}'=RUNNING --timeout=600s ;;
    keda)
      log "Waiting for the Python consumers and the ScaledObject"
      k -n "$CLOUD_NS" rollout status deployment/demo-pipeline-python --timeout=300s
      k -n "$CLOUD_NS" wait scaledobject/demo-pipeline-python --for=condition=Ready --timeout=120s ;;
  esac
}

start_load() {
  # A TestRun only runs once; a finished or failed one has to be replaced.
  log "Starting the k6 load"
  k -n "$EDGE_NS" delete testrun kafka-matrix --ignore-not-found
  manifests "$1" load | k apply -f -
}

cmd_up() {
  local backend=${1:-} with_load=1
  backend_arg "$backend"
  [ "${2:-}" = "--no-load" ] && with_load=0
  preflight "$backend"

  log "Deploying the $backend SUT and its monitors"
  manifests "$backend" sut | k apply -f -
  manifests "$backend" monitor | k apply -f -
  # Load only after the consumers run, like the Experiment's loadDelay;
  # otherwise the startup backlog dominates the first minutes.
  wait_ready "$backend"
  if [ "$with_load" = 1 ]; then
    start_load "$backend"
  fi

  cat <<TXT

$backend running standalone.
  status:     ./scripts/standalone.sh status
  restart k6: ./scripts/standalone.sh load $backend
  stop k6:    ./scripts/standalone.sh down --load-only
  remove:     ./scripts/standalone.sh down
TXT
  if [ "$backend" = flink ]; then
    echo "  Flink UI:   kubectl -n $CLOUD_NS port-forward svc/demo-pipeline-rest 8081"
  fi
}

cmd_load() {
  backend_arg "${1:-}"
  start_load "$1"
}

cmd_down() {
  local backend set sets="load monitor sut"
  case "${1:-}" in
    "") log "Deleting both backends, their monitors and the load" ;;
    --load-only)
      # The TestRun owns its runner pods, so deleting it stops k6; the SUT,
      # its monitors and the topic (with any backlog) stay.
      sets=load
      log "Deleting the k6 load (the SUT keeps running)" ;;
    *) die "unknown option for down: '$1' (try --Help)" ;;
  esac
  # Load first, so k6 stops producing before the consumers go away.
  # --ignore-not-found does not cover a kind whose CRD is not installed
  # (e.g. ScaledObject without keda), so a failure must not stop the rest.
  for set in $sets; do
    for backend in flink keda; do
      manifests "$backend" "$set" | k delete -f - --ignore-not-found \
        || log "some $backend/$set objects could not be deleted (see above)"
    done
  done
}

cmd_status() {
  k -n "$KAFKA_NS" get kafkatopic ml-input ml-output 2>/dev/null || true
  echo
  k -n "$CLOUD_NS" get flinkdeployment,deployment,scaledobject,hpa,pods 2>/dev/null || true
  echo
  k -n "$EDGE_NS" get testrun,pods 2>/dev/null || true
}

cmd_render() {
  local backend=${1:-} set
  backend_arg "$backend"
  for set in ${2:-sut monitor load}; do
    case "$set" in sut|monitor|load) ;; *) die "unknown set '$set'" ;; esac
    manifests "$backend" "$set"
  done
}

command="${1:-}"
[ $# -gt 0 ] && shift
case "$command" in
  up)     cmd_up "$@" ;;
  load)   cmd_load "$@" ;;
  down)   cmd_down "$@" ;;
  status) cmd_status ;;
  render) cmd_render "$@" ;;
  *)      usage 1 ;;
esac
