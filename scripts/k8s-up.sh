#!/usr/bin/env bash
# Build the images, load them into minikube, and deploy to the `emergency`
# namespace. Re-run after code changes: it reloads images and restarts pods.
#
#   scripts/k8s-up.sh               # images tagged :dev
#   TAG=review-v2 scripts/k8s-up.sh # any other tag; the manifests follow it
#
# Any failure (build, load, apply, or a workload that never becomes ready)
# stops the script with a non-zero exit and prints the pods and recent events.
set -euo pipefail
cd "$(dirname "$0")/.."

TAG="${TAG:-dev}"
NAMESPACE=emergency
PROFILE="${MINIKUBE_PROFILE:-minikube}"

if [[ ! "$TAG" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]]; then
  echo "error: TAG must be a valid image tag (letters, digits, '.', '_', '-'), got '$TAG'" >&2
  exit 2
fi

diagnose() {
  local status=$?
  echo >&2
  echo "error: deployment failed (exit $status). Current state:" >&2
  kubectl -n "$NAMESPACE" get pods -o wide >&2 || true
  kubectl -n "$NAMESPACE" get events --sort-by=.lastTimestamp 2>/dev/null | tail -n 20 >&2 || true
  exit "$status"
}
trap diagnose ERR

if [ "$(kubectl config current-context)" != "$PROFILE" ]; then
  echo "error: select kubectl context $PROFILE before deploying (MINIKUBE_PROFILE=$PROFILE)." >&2
  exit 2
fi

if ! kubectl -n "$NAMESPACE" get secret rabbitmq-credentials >/dev/null 2>&1; then
  echo "error: create broker credentials first: python scripts/create-rabbitmq-secret.py" >&2
  exit 2
fi

build() {  # build <image> <dockerfile> <context>
  echo "==> building $1:$TAG"
  docker build -q -t "$1:$TAG" -f "$2" "$3" >/dev/null
  echo "==> loading $1:$TAG into minikube"
  minikube -p "$PROFILE" image load --overwrite=true "$1:$TAG"
}

# The storage layer is Go; both binaries build from the repository root, where
# the Go module lives.
build emergency/coordinator cmd/coordinator/Dockerfile .
build emergency/storage-node cmd/storage-node/Dockerfile .
for service in request_service resource_service matching_service; do
  if [ -f "services/$service/Dockerfile" ]; then
    build "emergency/${service//_/-}" "services/$service/Dockerfile" .
  fi
done

# The manifests reference emergency/*:dev; render them with the tag just built,
# so a cluster never runs an image other than the one this script loaded.
rendered="$(mktemp)"
trap 'rm -f "$rendered"' EXIT
kubectl kustomize deploy/k8s \
  | sed -E "s#^([[:space:]]*image:[[:space:]]*emergency/[a-z0-9-]+):dev[[:space:]]*\$#\\1:${TAG}#" \
  > "$rendered"
if grep -En "image:[[:space:]]*emergency/[a-z0-9-]+:" "$rendered" | grep -v ":${TAG}\$" >&2; then
  echo "error: the images above were not retagged to :$TAG" >&2
  exit 1
fi

# A version with one coordinator kept its state on the volume of the claim
# coordinator-data. The first of the three gets that volume, and with it the
# record of which storage nodes are up to date. Each step can be repeated.
if kubectl -n "$NAMESPACE" get deployment coordinator >/dev/null 2>&1; then
  echo "==> replacing the single coordinator by a group of three"
  kubectl -n "$NAMESPACE" delete deployment coordinator --cascade=foreground --timeout=120s
fi
volume="$(kubectl get pv -o jsonpath='{.items[?(@.spec.claimRef.name=="coordinator-data")].metadata.name}')"
if [ -n "$volume" ]; then
  echo "==> giving the coordinator's volume to coordinator-0"
  kubectl patch pv "$volume" -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
  kubectl -n "$NAMESPACE" delete pvc coordinator-data --ignore-not-found --timeout=60s
  kubectl patch pv "$volume" --type=merge \
    -p '{"spec":{"claimRef":{"name":"data-coordinator-0","uid":null,"resourceVersion":null}}}'
fi

echo "==> applying manifests (images :$TAG)"
kubectl apply -f "$rendered" -l 'app!=storage-node'

echo "==> restarting workloads so they pick up the new images"
kubectl -n "$NAMESPACE" rollout restart deployment >/dev/null
kubectl -n "$NAMESPACE" rollout restart statefulset rabbitmq coordinator >/dev/null
kubectl -n "$NAMESPACE" rollout status deployment --timeout=180s
kubectl -n "$NAMESPACE" rollout status statefulset --timeout=180s

# Every storage node is up, and every shard has both copies up to date.
storage_ready() {
  local view
  view="$(kubectl get --raw "/api/v1/namespaces/$NAMESPACE/services/coordinator:8000/proxy/cluster" 2>/dev/null)" || return 1
  [ "$(grep -o '"node_id":"[^"]*","url":"[^"]*","state":"UP"' <<<"$view" | wc -l)" -eq 6 ]
}

wait_for_storage() {
  for _ in $(seq 60); do
    if storage_ready; then return 0; fi
    sleep 1
  done
  return 1
}

# One copy of every shard after the other, so that storage goes on meanwhile.
for copy in a b; do
  if kubectl -n "$NAMESPACE" get statefulset storage-s0-b >/dev/null 2>&1 && ! wait_for_storage; then
    echo "warning: some storage nodes are not up to date; updating anyway, which may interrupt their shards" >&2
  fi
  echo "==> updating copy $copy of every shard"
  kubectl apply -f "$rendered" -l "app=storage-node,copy=$copy"
  kubectl -n "$NAMESPACE" rollout restart statefulset -l "app=storage-node,copy=$copy" >/dev/null
  kubectl -n "$NAMESPACE" rollout status statefulset --timeout=180s
done
if ! wait_for_storage; then
  echo "error: the storage nodes are not all up and in sync" >&2
  false
fi

echo
echo "Done. Coordinator view of the cluster:"
echo "  kubectl -n $NAMESPACE port-forward svc/coordinator 8008:8000"
echo "  curl localhost:8008/cluster"
