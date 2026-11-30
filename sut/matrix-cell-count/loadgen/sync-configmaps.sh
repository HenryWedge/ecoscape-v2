#!/usr/bin/env bash
# One ConfigMap per k6 workload (script + common.js). The operator flattens it
# into /test/, which is why workloads import "./common.js".
#
# Usage:  ./loadgen/sync-configmaps.sh    Env: NAMESPACE (default: kafka)
source "$(dirname "${BASH_SOURCE[0]}")/../scripts/_common.sh"

NAMESPACE="${NAMESPACE:-kafka}"
WORKLOADS=loadgen/k6/workloads

log "Syncing k6 workload ConfigMaps into '$NAMESPACE' (context: $(kubectl config current-context))"

for testrun in "$WORKLOADS"/*/*.yaml; do
  # First name/file pair after "configMap:".
  read -r cm_name cm_file < <(awk '
    /^[[:space:]]*configMap:/       { in_cm = 1; next }
    in_cm && $1 == "name:" && !name { name = $2 }
    in_cm && $1 == "file:" && !file { file = $2 }
    name && file                    { exit }
    END                             { print name, file }' "$testrun")

  [ -n "$cm_name" ] && [ -n "$cm_file" ] || die "no spec.script.configMap in $testrun"
  workload="$(dirname "$testrun")/$cm_file"
  [ -f "$workload" ] || die "$testrun references a missing script: $workload"

  kubectl create configmap "$cm_name" --namespace "$NAMESPACE" \
    --from-file="$cm_file=$workload" --from-file="common.js=$WORKLOADS/common.js" \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  echo "    $cm_name <- $cm_file + common.js"
done
