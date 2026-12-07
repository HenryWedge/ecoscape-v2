#!/usr/bin/env bash
# Sourced by scripts/*.sh; cds to the repo root and loads VERSION, so every
# script works standalone from any directory.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
REPO_ROOT="$(pwd)"
source VERSION

log() { printf '\n\033[1;34m==>\033[0m %s\n' "$*"; }
die() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

helm_repo() {
  helm repo add "$1" "$2" >/dev/null 2>&1 || true
  helm repo update "$1" >/dev/null
}

# Images used by the build-and-push script; manifests for image tag checking are
# not present in this workspace (the new operator handles test runs).
MANIFESTS=()

# A stale manifest silently keeps the node's cached image (imagePullPolicy:
# IfNotPresent).
check_image_tags() {
  [ ${#MANIFESTS[@]} -eq 0 ] && return 0
  local stale
  stale=$(grep -Hn "image: .*christopherkonkel/" "${MANIFESTS[@]}" | grep -v ":${IMAGE_TAG}\$") || return 0
  die "VERSION has IMAGE_TAG=${IMAGE_TAG}, but:
$stale
  Fix with:  sed -i '' -E 's|(christopherkonkel/[a-z0-9-]+):[^ ]+|\\1:${IMAGE_TAG}|' ${MANIFESTS[*]}"
}
