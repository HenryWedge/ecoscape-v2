#!/usr/bin/env bash
# Delete everything this workspace deployed, so ./scripts/setup-infra.sh can be
# run from scratch again. Symmetric to ./scripts/setup-infra.sh:
#
#   Strimzi Kafka CRs (the operator also removes the broker PVC)
#     -> the workspace manifests in k8s/ (PrometheusRule, RBAC, ConfigMaps)
#     -> the 4 helm releases (k6, Strimzi, Flink operator, kube-prometheus-stack)
#     -> cert-manager
#     -> the namespaces (flink, kafka, system, cert-manager)
#     -> the CRDs the charts installed (helm never removes those)
#
# Order matters: the operators have to be alive while their CRs are deleted,
# otherwise the finalizers are never removed and the namespaces hang. The
# KafkaNodePool may only be deleted after the Kafka CR is gone - while the
# cluster exists the deletion is rejected and the node pool (which owns the
# broker pod and its PVC) survives as the root of the garbage collection.
#
# Usage: ./scripts/teardown.sh [options]
#   -y, --yes                do not ask for confirmation
#       --dry-run            print what would be deleted, change nothing
#       --keep-crds          keep the CRDs the charts installed
#       --keep-cert-manager  keep the cert-manager install
#       --context CTX        kubectl/helm context (default: current)
#       --timeout SECONDS    how long to wait for a resource to disappear
#       --purge-images       also remove the local docker images of this repo
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

ASSUME_YES=0
DRY_RUN=0
KEEP_CRDS=0
KEEP_CERT_MANAGER=0
PURGE_IMAGES=0
TIMEOUT=300
KCTX="$(kubectl config current-context 2>/dev/null || true)"
FAILURES=0
DRY_NOTE=""
MANIFEST_DIR="${MANIFEST_DIR:-$REPO_ROOT/k8s}"

while [ $# -gt 0 ]; do
  case "$1" in
    -y|--yes)               ASSUME_YES=1 ;;
    --dry-run)              DRY_RUN=1 ;;
    --keep-crds)            KEEP_CRDS=1 ;;
    --keep-cert-manager)    KEEP_CERT_MANAGER=1 ;;
    --purge-images)         PURGE_IMAGES=1 ;;
    --context)              KCTX="${2:-}"; shift ;;
    --timeout)              TIMEOUT="${2:-}"; shift ;;
    -h|--help)              awk 'NR>1 && /^#/ {sub(/^# ?/,""); print; next} NR>1 {exit}' "$0"; exit 0 ;;
    *) die "unknown option: $1" ;;
  esac
  shift
done

[ -n "$KCTX" ] || die "no kubectl context found (use --context)"

k() { kubectl --context "$KCTX" "$@"; }
h() { helm --kube-context "$KCTX" "$@"; }

warn() { printf '\033[1;33mWARN:\033[0m %s\n' "$*"; }
step() { printf '\n\033[1;36m==>\033[0m %s\n' "$*"; }

has_ns() { k get namespace "$1" >/dev/null 2>&1; }

# exists_label KIND SELECTOR - exit 0 while at least one object of KIND
# matches SELECTOR. "kubectl get -l" exits 0 even when nothing matches, so
# the number of returned objects is the check.
exists_label() {
  local kind=$1 selector=$2
  [ -n "$(k -n kafka get "$kind" -l "$selector" -o name 2>/dev/null)" ]
}

# crds_exist GROUP - exit 0 while a CRD of GROUP still exists.
crds_exist() {
  k get crd -o name 2>/dev/null | grep -qE "/[^/]+\.${1}\$"
}

# A stuck operator leaves finalizers on its CRs, and a namespace only
# terminates once every object in it is gone. Strip them so a broken teardown
# of an earlier step cannot block this one.
strip_finalizers() {
  local ns=$1 kind obj
  for kind in pods deployments statefulsets daemonsets replicasets services \
              configmaps secrets serviceaccounts jobs cronjobs \
              persistentvolumeclaims flinkdeployments flinksessionjobs \
              flinkstatesnapshots flinkbluegreendeployments \
              kafka kafkatopics kafkanodepools kafkarebalances \
              strimzipodsets \
              testruns certificates issuers podmonitors prometheusrules; do
    for obj in $(k -n "$ns" get "$kind" -o name 2>/dev/null || true); do
      k -n "$ns" patch "$obj" --type=merge \
        -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
    done
  done
}

# Run a destructive command. A failure is reported but does not abort the
# teardown (the later steps clean up what is left). "Resource type does not
# exist" just means the CRD was already deleted - that is not a failure.
run() {
  if [ "$DRY_RUN" = 1 ]; then
    printf '  \033[0;90m[dry-run]\033[0m %s\n' "$*"
    return 0
  fi
  local out
  local -a cmd=("$@")
  # "kubectl delete" waits until the object is gone. That blocks forever when
  # a finalizer is never removed - a KafkaTopic whose cluster is already gone,
  # for example - so the wait is switched off here. The wait_gone calls after
  # the deletes do the waiting, with a timeout.
  case " ${cmd[*]} " in
    *" delete "*) cmd+=(--wait=false) ;;
  esac
  if out="$("${cmd[@]}" 2>&1)"; then
    [ -n "$out" ] && printf '%s\n' "$out" | sed 's/^/  /'
    return 0
  fi
  if printf '%s' "$out" | grep -qE "doesn't have a resource type|no matches for kind|not found"; then
    printf '  (skipped, already gone) %s\n' "$*"
    return 0
  fi
  FAILURES=$((FAILURES + 1))
  warn "command failed (continuing): $*"
  printf '%s\n' "$out" | sed 's/^/  /'
}

# wait_gone TIMEOUT DESCRIPTION COMMAND... - block until COMMAND fails (i.e.
# the resource is gone) or the timeout expires. A timeout is reported but does
# not abort the teardown: the later steps clean up what is left, and the
# script must not die here (set -e is on).
wait_gone() {
  local timeout=$1 desc=$2
  shift 2
  if [ "$DRY_RUN" = 1 ]; then
    return 0
  fi
  local waited=0
  printf '  waiting for %s to disappear (up to %ss)\n' "$desc" "$timeout"
  while "$@" >/dev/null 2>&1; do
    if [ "$waited" -ge "$timeout" ]; then
      warn "timed out after ${timeout}s waiting for $desc to disappear"
      FAILURES=$((FAILURES + 1))
      return 0
    fi
    sleep 3
    waited=$((waited + 3))
  done
  return 0
}

plan() {
  cat <<'TXT'
  helm releases   flink-kubernetes-operator (flink), strimzi-cluster-operator (kafka),
                  k6-operator (kafka), kube-prometheus-stack (system)
  namespaces     flink, kafka, system, cert-manager
  CRDs           flink.apache.org, kafka.strimzi.io, core.strimzi.io, k6.io,
                 monitoring.coreos.com, cert-manager.io
  plus           the Kafka CRs and their PVC, the workspace manifests in k8s/,
                 the cert-manager install
TXT
}

if [ "$DRY_RUN" = 1 ]; then
  DRY_NOTE=" (dry run - nothing was changed)"
  step "Dry run - nothing is deleted"
  plan
elif [ "$ASSUME_YES" != 1 ]; then
  step "About to delete everything of this workspace in context '$KCTX':"
  plan
  printf '\nContinue? [y/N] '
  read -r answer || answer=""
  case "$answer" in
    y|Y|yes|YES) ;;
    *) echo "Aborted, nothing deleted."; exit 1 ;;
  esac
fi

# ---------------------------------------------------------------------------
step "[1/7] Deleting the Kafka CRs (Strimzi removes the pods, secrets, PVC)"
# The order in this step is important:
#  * the topics belong to the cluster, delete them while it still exists
#  * the Kafka CR next: the operator removes its pods, secrets and PVC
#    (deleteClaim: true) and only then the CR itself
#  * the KafkaNodePool last of the CRs: while the Kafka CR exists, Strimzi
#    rejects the deletion. The node pool owns the StrimziPodSet with the
#    broker pod, so a surviving node pool keeps the PVC bound and the
#    namespace from terminating.
run k -n kafka delete kafkatopic --all --ignore-not-found
run k -n kafka delete kafka demo-kafka --ignore-not-found
wait_gone "$TIMEOUT" "kafka/demo-kafka" k -n kafka get kafka demo-kafka
run k -n kafka delete kafkanodepool --all --ignore-not-found
wait_gone "$TIMEOUT" "the KafkaNodePools" exists_label kafkanodepool strimzi.io/cluster=demo-kafka
# The node pool owns the StrimziPodSet, which owns the broker pod. If the
# Kafka CR is already gone (a previous run, or the operator handed the
# cleanup to garbage collection), the GC never reaches them and the pod
# keeps the PVC bound. Delete the leftovers explicitly: the pod first, then
# the PVC.
run k -n kafka delete strimzipodset --all --ignore-not-found
run k -n kafka delete pod -l strimzi.io/cluster=demo-kafka --ignore-not-found --wait=false
wait_gone "$TIMEOUT" "the broker pods" exists_label pod strimzi.io/cluster=demo-kafka
# deleteClaim: true in k8s/03 makes the operator delete the PVC, but only
# while it runs. Delete the claim here as well - and before waiting for it:
# a claim that is still mounted by a broker pod stays in Terminating state
# because of the pvc-protection finalizer.
run k -n kafka delete pvc -l strimzi.io/cluster=demo-kafka --ignore-not-found --wait=false
wait_gone "$TIMEOUT" "the Kafka PVCs" exists_label pvc strimzi.io/cluster=demo-kafka
if [ "$DRY_RUN" = 0 ]; then
  # Still there? The pvc-protection finalizer is only dropped when no pod uses
  # the claim; remove it so the namespace can terminate.
  for pvc in $(k -n kafka get pvc -l strimzi.io/cluster=demo-kafka -o name 2>/dev/null || true); do
    k -n kafka patch "$pvc" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
  done
  # The Kafka CRs carry finalizers of the operator. Without the cluster the
  # topic operator cannot delete the topic, so it never drops the finalizer
  # and the CR stays in Terminating forever - that alone keeps the namespace
  # from terminating. Remove them.
  for kind in kafka kafkatopic kafkanodepool; do
    for obj in $(k -n kafka get "$kind" -o name 2>/dev/null || true); do
      k -n kafka patch "$obj" --type=merge \
        -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
    done
  done
  # The KafkaTopic CRs could not be deleted while the cluster was terminating.
  # Without the cluster they are only garbage, but remove them anyway - a
  # rejection here must not fail the teardown.
  k -n kafka delete kafkatopic --all --ignore-not-found --wait=false >/dev/null 2>&1 || true
fi

# ---------------------------------------------------------------------------
step "[2/7] Deleting the workspace manifests in k8s/"
if [ -d "$MANIFEST_DIR" ]; then
  for manifest in "$MANIFEST_DIR"/*.yaml; do
    [ -e "$manifest" ] || continue
    case "$(basename "$manifest")" in
      # 00 is the namespaces (deleted in step 5), 02 are helm values files.
      00-namespaces.yaml|02-flink-operator-values.yaml) continue ;;
    esac
    run k delete -f "$manifest" --ignore-not-found
  done
else
  warn "manifest directory not found: $MANIFEST_DIR"
fi

# ---------------------------------------------------------------------------
step "[3/7] Uninstalling the helm releases"
uninstall() {
  local release=$1 ns=$2
  if [ "$DRY_RUN" = 1 ]; then
    printf '  \033[0;90m[dry-run]\033[0m helm uninstall %s -n %s\n' "$release" "$ns"
    return 0
  fi
  # No --wait: the resources are deleted in the background, the namespace
  # deletion in step 5 waits for them (and strips stuck finalizers). Waiting
  # here would leave the release in the "uninstalling" state on a timeout,
  # and that blocks the next helm install.
  if ! h uninstall "$release" --namespace "$ns" --ignore-not-found; then
    warn "helm uninstall $release failed"
  fi
  if h status "$release" --namespace "$ns" >/dev/null 2>&1; then
    warn "helm release $release is still registered, dropping its release record"
    k -n "$ns" delete secret -l "owner=helm,name=$release" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  fi
}
uninstall k6-operator kafka
uninstall strimzi-cluster-operator kafka
uninstall flink-kubernetes-operator flink
uninstall kube-prometheus-stack system

# ---------------------------------------------------------------------------
if [ "$KEEP_CERT_MANAGER" = 0 ]; then
  step "[4/7] Removing cert-manager"
  # cert-manager is applied from a static manifest, so its cluster roles,
  # bindings and webhook configurations are not helm-managed: delete them by
  # name / label. Its CRDs go away with the namespace + the CRD sweep in 6.
  run k delete mutatingwebhookconfiguration cert-manager-webhook --ignore-not-found
  run k delete validatingwebhookconfiguration cert-manager-webhook --ignore-not-found
  run k delete clusterrole -l 'app in (cert-manager,cainjector)' --ignore-not-found
  run k delete clusterrolebinding -l 'app in (cert-manager,cainjector)' --ignore-not-found
  # The Certificate/Issuer of the Flink operator webhook (normally removed
  # with the flink release) would keep the namespace from terminating.
  if has_ns flink; then
    run k -n flink delete certificate --all --ignore-not-found
    run k -n flink delete issuer --all --ignore-not-found
  fi
else
  step "[4/7] Keeping cert-manager (--keep-cert-manager)"
fi

# ---------------------------------------------------------------------------
step "[5/7] Deleting the namespaces"
NAMESPACES="flink kafka system"
if [ "$KEEP_CERT_MANAGER" = 0 ]; then
  NAMESPACES="$NAMESPACES cert-manager"
fi
for ns in $NAMESPACES; do
  run k delete namespace "$ns" --ignore-not-found --wait=false
done
for ns in $NAMESPACES; do
  wait_gone "$TIMEOUT" "namespace/$ns" k get namespace "$ns"
done
if [ "$DRY_RUN" = 0 ]; then
  for ns in $NAMESPACES; do
    if has_ns "$ns"; then
      warn "namespace/$ns is still terminating, forcing the remaining pods down"
      k -n "$ns" delete pods --all --force --grace-period=0 --wait=false >/dev/null 2>&1 || true
      strip_finalizers "$ns"
      wait_gone 60 "namespace/$ns" k get namespace "$ns"
    fi
    if has_ns "$ns"; then
      warn "namespace/$ns could not be deleted, blocking resources:"
      k -n "$ns" get all,pvc,configmap,secret,serviceaccount,podmonitor,prometheusrule 2>/dev/null || true
    fi
  done
fi

# ---------------------------------------------------------------------------
if [ "$KEEP_CRDS" = 0 ]; then
  step "[6/7] Deleting the CRDs the charts installed (helm never removes those)"
  # The kube-prometheus-stack admission webhook is patched in by a pre-install
  # hook, so it outlives the release and would break once the CRDs are gone.
  run k delete mutatingwebhookconfiguration kube-prometheus-stack-admission --ignore-not-found
  run k delete validatingwebhookconfiguration kube-prometheus-stack-admission --ignore-not-found
  run k delete clusterrole kube-prometheus-stack-admission --ignore-not-found
  run k delete clusterrolebinding kube-prometheus-stack-admission --ignore-not-found
  for group in flink.apache.org kafka.strimzi.io core.strimzi.io k6.io \
                monitoring.coreos.com cert-manager.io; do
    crds="$(k get crd -o name 2>/dev/null | grep -E "/[^/]+\.${group}\$" || true)"
    if [ -z "$crds" ]; then
      continue
    fi
    for crd in $crds; do
      run k delete crd "${crd##*/}" --ignore-not-found
    done
    # A CRD keeps the cleanup finalizer until its custom resources are gone,
    # so it stays in Terminating for a while. Wait for it, otherwise the
    # final check reports leftovers that are about to disappear.
    wait_gone "$TIMEOUT" "the CRDs of $group" crds_exist "$group"
  done
else
  step "[6/7] Keeping the CRDs (--keep-crds)"
fi

# ---------------------------------------------------------------------------
step "[7/7] Final check"
leftovers=0
if [ "$DRY_RUN" = 0 ]; then
  for ns in flink kafka system; do
    if has_ns "$ns"; then
      warn "namespace/$ns still exists"
      leftovers=$((leftovers + 1))
    fi
  done
  for release in flink-kubernetes-operator:flink strimzi-cluster-operator:kafka \
                 k6-operator:kafka kube-prometheus-stack:system; do
    if h status "${release%%:*}" --namespace "${release##*:}" >/dev/null 2>&1; then
      warn "helm release ${release%%:*} still exists"
      leftovers=$((leftovers + 1))
    fi
  done
  if [ "$KEEP_CRDS" = 0 ]; then
    for group in flink.apache.org kafka.strimzi.io core.strimzi.io k6.io \
                  monitoring.coreos.com cert-manager.io; do
      if k get crd -o name 2>/dev/null | grep -qE "/[^/]+\.${group}\$"; then
        warn "CRDs of group $group still exist"
        leftovers=$((leftovers + 1))
      fi
    done
  fi

  if [ "$PURGE_IMAGES" = 1 ]; then
    step "Removing the local docker images"
    REGISTRY="${REGISTRY:-ghcr.io/christopherkonkel}"
    for image in flink-demo k6; do
      if ! docker rmi "$REGISTRY/$image:$IMAGE_TAG" >/dev/null 2>&1; then
        echo "    (no local image $REGISTRY/$image:$IMAGE_TAG)"
      fi
    done
  fi
fi

cat <<TXT

Teardown finished$DRY_NOTE.
  remaining resources: $leftovers
  failed commands:     $FAILURES
  start over with:     ./scripts/setup-infra.sh
TXT

if [ "$leftovers" -ne 0 ] || [ "$FAILURES" -ne 0 ]; then
  exit 1
fi
