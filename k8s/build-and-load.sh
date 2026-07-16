#!/usr/bin/env bash
#
# Builds the producer/consumer images and loads them into a local Kubernetes
# cluster's image store. Kubernetes doesn't build images -- it only pulls
# them from somewhere -- so for a local k3d/minikube cluster with no
# registry, the image has to be built on the host and explicitly loaded in,
# or the pod will just sit in ImagePullBackOff.
#
# Usage:
#   ./k8s/build-and-load.sh k3d [cluster-name]       # default cluster name: sales-analytics
#   ./k8s/build-and-load.sh minikube
#
set -euo pipefail

TOOL="${1:-}"
CLUSTER_NAME="${2:-sales-analytics}"

if [[ "$TOOL" != "k3d" && "$TOOL" != "minikube" ]]; then
  echo "Usage: $0 <k3d|minikube> [cluster-name]"
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "Building sales-producer:k8s ..."
docker build -f producer/Dockerfile -t sales-producer:k8s .

echo "Building sales-consumer:k8s ..."
docker build -f consumer/Dockerfile -t sales-consumer:k8s .

if [[ "$TOOL" == "k3d" ]]; then
  echo "Loading images into k3d cluster '$CLUSTER_NAME' ..."
  k3d image import sales-producer:k8s sales-consumer:k8s -c "$CLUSTER_NAME"
else
  echo "Loading images into minikube ..."
  minikube image load sales-producer:k8s
  minikube image load sales-consumer:k8s
fi

echo "Done. Images built and loaded -- ready for 'kubectl apply -f k8s/'."
