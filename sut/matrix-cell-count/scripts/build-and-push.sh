#!/usr/bin/env bash
# Build the Flink jar and push all images (the two SUT backends, flink-demo and
# python-demo, plus the k6 load generator). Bump IMAGE_TAG in VERSION when a jar
# or image changes. Usage: ./scripts/build-and-push.sh  Env: REGISTRY, PLATFORMS
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

REGISTRY="${REGISTRY:-ghcr.io/christopherkonkel}"
PLATFORMS="${PLATFORMS:-linux/amd64}"

check_image_tags

log "Building the Flink job jar (Flink $FLINK_VERSION)"
mvn -f flink-demo/pom.xml clean package

build() {
  local image="${REGISTRY}/$1:${IMAGE_TAG}" dockerfile="$2" context="$3"
  shift 3
  log "Building + pushing $image"
  docker buildx build --platform "$PLATFORMS" "$@" -t "$image" -f "$dockerfile" --push "$context"
}

build flink-demo flink-demo/Dockerfile . --build-arg "FLINK_VERSION=${FLINK_VERSION}"
# The KEDA backend. No compile step: the Dockerfile installs the pinned wheels
# from python-demo/requirements.txt and copies the package.
build python-demo python-demo/Dockerfile . --build-arg "PYTHON_VERSION=${PYTHON_VERSION}"
build k6 loadgen/k6/setup/Dockerfile loadgen/k6/setup

log "Pushed all images at tag ${IMAGE_TAG}"
