#!/usr/bin/env bash
# Copyright 2026 David Greco
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# End-to-end Kubernetes Helm integration test using kind.
# Spins up a temporary kind cluster, installs deploy/helm/tripatha, waits for
# StatefulSet readiness, and verifies /health, /metrics, SPARQL INSERT/SELECT,
# and SHACL /sparql/validate over a port-forwarded Service.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
CHART_DIR="$SCRIPT_DIR/tripatha"
CLUSTER_NAME="tripatha-it"
NAMESPACE="tripatha-it"
KUBE_CONTEXT=""
IMAGE_REPO="ghcr.io/dgreco/tripatha"
IMAGE_TAG="latest"
KEEP_CLUSTER="false"
LOCAL_PORT="18080"

while [ $# -gt 0 ]; do
    case "$1" in
        --cluster) CLUSTER_NAME="$2"; shift 2 ;;
        --namespace) NAMESPACE="$2"; shift 2 ;;
        --context) KUBE_CONTEXT="$2"; shift 2 ;;
        --image) IMAGE_REPO="$2"; shift 2 ;;
        --tag) IMAGE_TAG="$2"; shift 2 ;;
        --port) LOCAL_PORT="$2"; shift 2 ;;
        --keep) KEEP_CLUSTER="true"; shift ;;
        -h|--help)
            echo "Usage: $0 [--context CTX] [--cluster NAME] [--namespace NS] [--image REPO] [--tag TAG] [--port PORT] [--keep]"
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            exit 2
            ;;
    esac
done

REQUIRED_BINS="kubectl helm curl"
if [ -z "$KUBE_CONTEXT" ]; then
    REQUIRED_BINS="kind docker $REQUIRED_BINS"
fi
for bin in $REQUIRED_BINS; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        echo "Error: required tool '$bin' not found in PATH" >&2
        exit 1
    fi
done

KUBECTL_ARGS=()
HELM_ARGS=()
if [ -n "$KUBE_CONTEXT" ]; then
    KUBECTL_ARGS=(--context "$KUBE_CONTEXT")
    HELM_ARGS=(--kube-context "$KUBE_CONTEXT")
fi

PF_PID=""
cleanup() {
    if [ -n "$PF_PID" ]; then
        kill "$PF_PID" 2>/dev/null || true
    fi
    if [ "$KEEP_CLUSTER" != "true" ]; then
        if [ -n "$KUBE_CONTEXT" ]; then
            helm "${HELM_ARGS[@]}" uninstall tripatha -n "$NAMESPACE" >/dev/null 2>&1 || true
            kubectl "${KUBECTL_ARGS[@]}" delete namespace "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true
        else
            kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
        fi
    fi
}
trap cleanup EXIT

echo "==> Linting Helm chart ($CHART_DIR)"
helm lint "$CHART_DIR"

if [ -z "$KUBE_CONTEXT" ]; then
    echo "==> Creating kind cluster '$CLUSTER_NAME'"
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
    kind create cluster --name "$CLUSTER_NAME" --wait 90s

    # Pre-load local image into kind when possible (multi-arch OCI indexes may fall back to pull)
    if docker image inspect "${IMAGE_REPO}:${IMAGE_TAG}" >/dev/null 2>&1; then
        echo "==> Attempting to load local image ${IMAGE_REPO}:${IMAGE_TAG} into kind"
        kind load docker-image "${IMAGE_REPO}:${IMAGE_TAG}" --name "$CLUSTER_NAME" \
            || echo "    (multi-arch local index; letting kind pull ${IMAGE_REPO}:${IMAGE_TAG} directly)"
    fi
else
    echo "==> Using existing Kubernetes context '$KUBE_CONTEXT'"
fi

echo "==> Installing Tripatha Helm chart into namespace '$NAMESPACE'"
helm "${HELM_ARGS[@]}" upgrade --install tripatha "$CHART_DIR" \
    --namespace "$NAMESPACE" --create-namespace \
    --set image.repository="$IMAGE_REPO" \
    --set image.tag="$IMAGE_TAG" \
    --set image.pullPolicy=IfNotPresent \
    --set backend=rocksdb \
    --set rocksdb.path=/var/lib/tripatha \
    --set persistence.enabled=false \
    --set heap=512m \
    --set resources.requests.cpu=250m \
    --set resources.requests.memory=768Mi \
    --set resources.limits.memory=1Gi \
    --wait --timeout 180s

echo "==> Verifying StatefulSet rollout"
kubectl "${KUBECTL_ARGS[@]}" -n "$NAMESPACE" rollout status statefulset/tripatha --timeout=120s

echo "==> Port-forwarding svc/tripatha to localhost:${LOCAL_PORT}"
kubectl "${KUBECTL_ARGS[@]}" -n "$NAMESPACE" port-forward svc/tripatha "${LOCAL_PORT}:8080" >/tmp/tripatha-k8s-pf.log 2>&1 &
PF_PID=$!

for _ in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:${LOCAL_PORT}/health" >/dev/null 2>&1; then
        break
    fi
    sleep 1
done

echo "==> Checking GET /health"
HEALTH="$(curl -fsS "http://127.0.0.1:${LOCAL_PORT}/health")"
echo "    $HEALTH"
echo "$HEALTH" | grep -q '"status":"UP"'
echo "$HEALTH" | grep -q '"backend":"rocksdb"'

echo "==> Checking GET /metrics"
METRICS="$(curl -fsS "http://127.0.0.1:${LOCAL_PORT}/metrics")"
echo "$METRICS" | grep -q 'tripatha_backend_info{backend="rocksdb"} 1'

echo "==> Running SPARQL INSERT DATA + SELECT"
curl -fsS -X POST "http://127.0.0.1:${LOCAL_PORT}/sparql" \
    -H "Content-Type: application/sparql-update" \
    --data 'INSERT DATA { <urn:k8s:pod> <urn:k8s:status> "healthy" . }'
SELECT_RES="$(curl -fsS -G "http://127.0.0.1:${LOCAL_PORT}/sparql" \
    -H "Accept: text/tab-separated-values" \
    --data-urlencode 'query=SELECT ?s WHERE { <urn:k8s:pod> <urn:k8s:status> ?s }')"
echo "    $SELECT_RES"
echo "$SELECT_RES" | grep -q '"healthy"'

echo "==> Checking SHACL POST /sparql/validate"
SHACL_HEADERS="$(curl -fsS -D - -o /dev/null -X POST "http://127.0.0.1:${LOCAL_PORT}/sparql/validate" \
    -H "Content-Type: text/turtle" \
    --data-raw '@prefix sh: <http://www.w3.org/ns/shacl#> . <urn:s> a sh:NodeShape .')"
echo "$SHACL_HEADERS" | grep -qi 'X-SHACL-Conforms: true'

echo "==> Kubernetes kind Helm integration test PASSED!"
