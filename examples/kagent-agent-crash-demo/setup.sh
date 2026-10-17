#!/usr/bin/env bash

# Copyright 2026 checkpointd authors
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

# Sets up a kind cluster with kagent (built from the third-party/kagent
# submodule), checkpointd underneath it (two replicas on a shared PostgreSQL
# event log), and both demo agents (chat-agent, reviewer-agent) deployed as
# kagent Agents whose Harness runs them under checkpointd.
#
# Nothing in the cluster uses a service outside it: the agents and kagent's
# default ModelConfig both use the in-cluster llama.cpp server. Setup itself
# still downloads images, Go modules, helm, and the model weights.
#
# Assumes: docker (with buildx), kind, kubectl, go, git, make, envsubst, jq, and curl are installed and working.
#
# Usage: examples/kagent-agent-crash-demo/setup.sh
#
# Env overrides:
#   KIND_CLUSTER_NAME   kind cluster to create (default: kagent-agent-crash-demo)
#   HELM_VERSION        helm release to download when helm is not on PATH (default: v3.18.0, the version kagent's CI uses)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
K8S_DIR="$SCRIPT_DIR/manifests"
KAGENT_DIR="$REPO_ROOT/third-party/kagent"
cd "$REPO_ROOT"

log() { echo "[kagent-agent-crash-demo setup] $*" >&2; }
fail() { echo "[kagent-agent-crash-demo setup] FAIL: $*" >&2; exit 1; }

NS="kagent-agent-crash-demo"
IMAGE_TAG="dev"
# kagent's own kind setup always serves its registry here.
REGISTRY="localhost:5001"

KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-kagent-agent-crash-demo}"
KUBECTL_CONTEXT="kind-${KIND_CLUSTER_NAME}"
run_kubectl() { kubectl --context "$KUBECTL_CONTEXT" "$@"; }
HELM_VERSION="${HELM_VERSION:-v3.18.0}"

log "checking docker, buildx, kind, kubectl, go, git, make, envsubst, jq, curl"
command -v docker >/dev/null 2>&1 || fail "docker not found on PATH"
docker info >/dev/null 2>&1 || fail "docker is installed but not usable (daemon not reachable) -- please fix docker first"
docker buildx version >/dev/null 2>&1 || fail "docker buildx not available (kagent's image build uses it)"
command -v kind >/dev/null 2>&1 || fail "kind not found on PATH"
command -v kubectl >/dev/null 2>&1 || fail "kubectl not found on PATH"
command -v go >/dev/null 2>&1 || fail "go not found on PATH"
command -v git >/dev/null 2>&1 || fail "git not found on PATH"
command -v make >/dev/null 2>&1 || fail "make not found on PATH"
command -v envsubst >/dev/null 2>&1 || fail "envsubst not found on PATH (part of gettext-base, used to render manifests)"
command -v jq >/dev/null 2>&1 || fail "jq not found on PATH (kagent's build uses it)"
command -v curl >/dev/null 2>&1 || fail "curl not found on PATH"

WORKDIR="$(mktemp -d -t kagent-agent-crash-demo.XXXXXXXX)"
cleanup() {
  rm -rf "$WORKDIR"
}
trap cleanup EXIT

if [[ ! -f "$KAGENT_DIR/Makefile" ]]; then
  log "initializing the third-party/kagent submodule"
  git submodule update --init third-party/kagent || fail "could not initialize the third-party/kagent submodule"
fi
log "using kagent from third-party/kagent at $(git -C "$KAGENT_DIR" rev-parse --short HEAD)$(git -C "$KAGENT_DIR" diff --quiet HEAD || echo ' (with local changes)')"

# kagent packages its charts with the helm binary.
if ! command -v helm >/dev/null 2>&1; then
  log "helm not found on PATH -- downloading helm $HELM_VERSION for this run"
  mkdir -p "$WORKDIR/bin"
  curl -fsSL "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz" | tar -xz -C "$WORKDIR" linux-amd64/helm \
    || fail "could not download helm $HELM_VERSION"
  mv "$WORKDIR/linux-amd64/helm" "$WORKDIR/bin/helm"
  export PATH="$WORKDIR/bin:$PATH"
fi

# CI=true skips kagent's protobuf regeneration, since its generated code is committed.
run_kagent_make() {
  make -C "$KAGENT_DIR" CI=true KIND_CLUSTER_NAME="$KIND_CLUSTER_NAME" "$@"
}

# kagent_var prints a variable of kagent's Makefile, so this script installs exactly what kagent's own targets would.
kagent_var() {
  run_kagent_make -s --no-print-directory --eval 'print-var-%: ; @echo $($*)' "print-var-$1"
}

log "creating kind cluster '$KIND_CLUSTER_NAME' and its registry ($REGISTRY) with kagent's own kind setup"
(cd "$KAGENT_DIR" && KIND_CLUSTER_NAME="$KIND_CLUSTER_NAME" bash ./scripts/kind/setup-kind.sh) \
  || fail "kind cluster creation failed"

log "building and pushing kagent's images from third-party/kagent -- this is the slow part"
run_kagent_make build || fail "kagent image build failed"

log "building the kagent CLI and charts"
run_kagent_make build-cli-local helm-dev || fail "kagent CLI or chart build failed"

# These are the files kagent's kagent-cli-deploy target writes, plus kagent-values.yaml.
# kagent-values.yaml points kagent's default ModelConfig at the in-cluster llama.cpp server instead of OpenAI.
KAGENT_VERSION="$(kagent_var VERSION)"
SUBSTRATE_REPO="$(kagent_var SUBSTRATE_REPO)"
SUBSTRATE_VERSION="$(kagent_var SUBSTRATE_VERSION)"
SUBSTRATE_PODCERT_REPO="$(kagent_var SUBSTRATE_PODCERT_REPO)"
SUBSTRATE_PODCERT_VERSION="$(kagent_var SUBSTRATE_PODCERT_VERSION)"
[[ -n "$KAGENT_VERSION" && -n "$SUBSTRATE_VERSION" ]] || fail "could not read kagent's version variables from its Makefile"
mkdir -p "$WORKDIR/install"
cat >"$WORKDIR/install/local-values.yaml" <<VALUES
registry: "$REGISTRY"
tag: "$KAGENT_VERSION"
imagePullPolicy: Always
controller: {image: {pullPolicy: Always}}
ui: {image: {pullPolicy: Always}}
VALUES
# Lists replace kagent install's own, so they repeat its kagent controller and ate-client entries.
# checkpointd manages the demo's actors as a bootstrap owner, and reaches them through atenet-router.
cat >"$WORKDIR/install/local-substrate-values.yaml" <<VALUES
ateApi:
  extraArgs: [--template-resync-interval=250ms]
  authorization:
    bootstrapOwners:
      - "spiffe://cluster.local/ns/kagent/sa/kagent-controller"
      - "system:serviceaccount:ate-system:ate-client"
      - "system:serviceaccount:$NS:checkpointd-server"
atenetRouter:
  ingressAllowedSPIFFEIDs:
    - "spiffe://cluster.local/ns/kagent/sa/kagent-controller"
    - "spiffe://cluster.local/ns/$NS/sa/checkpointd-server"
VALUES
cat >"$WORKDIR/install/local-atelet-values.yaml" <<VALUES
atelet:
  extraArgs: [--localhost-registry-replacement=kind-registry:5000]
VALUES
cat >"$WORKDIR/install/local-config.yaml" <<VALUES
install:
  defaultModelProvider: OpenAI
  kagent:
    repository: "$KAGENT_DIR/helm/"
    version: "$KAGENT_VERSION"
    valuesFiles: [$WORKDIR/install/local-values.yaml, $SCRIPT_DIR/kagent-values.yaml]
  substrate:
    repository: "$SUBSTRATE_REPO/"
    version: "$SUBSTRATE_VERSION"
    valuesFiles: [$WORKDIR/install/local-substrate-values.yaml]
  atelet:
    valuesFiles: [$WORKDIR/install/local-atelet-values.yaml]
  podCertificate:
    repository: "$SUBSTRATE_PODCERT_REPO/"
    version: "$SUBSTRATE_PODCERT_VERSION"
VALUES

log "installing kagent, Agent Substrate, and kagent's development PostgreSQL with 'kagent install'"
kind get kubeconfig --name "$KIND_CLUSTER_NAME" >"$WORKDIR/kubeconfig" || fail "could not read the kubeconfig of '$KIND_CLUSTER_NAME'"
run_kubectl create namespace kagent --dry-run=client -o yaml | run_kubectl apply -f -
# kagent install requires a key for its default provider, and llama.cpp ignores it.
KUBECONFIG="$WORKDIR/kubeconfig" OPENAI_API_KEY=unused-by-llama-cpp \
  "$KAGENT_DIR/go/core/bin/kagent-local" --config "$WORKDIR/install/local-config.yaml" install \
  || fail "kagent install failed"

# kagent's own WorkerPool uses the worker image published for its Substrate fork, so this demo's pool does too.
ATEOM_IMAGE="ghcr.io/kagent-dev/substrate/ateworker-gvisor:v${SUBSTRATE_VERSION}"
log "  using ateomImage: $ATEOM_IMAGE"

build_and_push() {
  local dockerfile=$1 target=$2 name=$3
  local ref="$REGISTRY/kagent-agent-crash-demo/$name:$IMAGE_TAG"
  log "  building $name ($target)"
  # A failed build must fail explicitly because set -e does not apply inside command substitutions.
  docker build --target "$target" -f "$dockerfile" -t "$ref" "$REPO_ROOT" >&2 || fail "docker build of $name failed"
  log "  pushing $name"
  local digest
  digest="$(docker push "$ref" 2>&1 | tee >(cat >&2) | grep -oE 'digest: sha256:[0-9a-f]+' | awk '{print $2}')"
  [[ -n "$digest" ]] || fail "could not determine pushed digest for $ref"
  # kagent requires Harness images to be pinned by digest.
  echo "$REGISTRY/kagent-agent-crash-demo/$name@$digest"
}
log "building and pushing the demo's images (tag: $IMAGE_TAG)"
CHECKPOINTD_IMAGE="$(build_and_push "$REPO_ROOT/cmd/Dockerfile" checkpointd checkpointd)"
CHAT_AGENT_IMAGE="$(build_and_push "$SCRIPT_DIR/agents.Dockerfile" chat-agent chat-agent)"
REVIEWER_AGENT_IMAGE="$(build_and_push "$SCRIPT_DIR/agents.Dockerfile" reviewer-agent reviewer-agent)"
CRASH_LEDGER_IMAGE="$(build_and_push "$SCRIPT_DIR/agents.Dockerfile" crash-ledger crash-ledger)"

log "rendering manifests"
export ATEOM_IMAGE CHECKPOINTD_IMAGE CHAT_AGENT_IMAGE REVIEWER_AGENT_IMAGE CRASH_LEDGER_IMAGE
render_vars='${ATEOM_IMAGE} ${CHECKPOINTD_IMAGE} ${CHAT_AGENT_IMAGE} ${REVIEWER_AGENT_IMAGE} ${CRASH_LEDGER_IMAGE}'
mkdir -p "$WORKDIR/manifests"
for f in "$K8S_DIR"/*.yaml; do
  envsubst "$render_vars" < "$f" > "$WORKDIR/manifests/$(basename "$f")"
done

run_kubectl apply -f "$WORKDIR/manifests/00-namespace.yaml"
run_kubectl apply -f "$WORKDIR/manifests/10-workerpool.yaml"
run_kubectl apply -f "$WORKDIR/manifests/05-llama-completion.yaml"
run_kubectl apply -f "$WORKDIR/manifests/07-crash-ledger.yaml"

log "waiting for the WorkerPool to report Ready (up to 5 minutes)"
workerpool_ready=0
for _ in $(seq 1 150); do
  ready="$(run_kubectl -n "$NS" get workerpool kagent-agent-crash-demo -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
  want="$(run_kubectl -n "$NS" get workerpool kagent-agent-crash-demo -o jsonpath='{.spec.replicas}' 2>/dev/null || true)"
  if [[ -n "$ready" && -n "$want" && "$ready" == "$want" ]]; then
    workerpool_ready=1
    break
  fi
  sleep 2
done
[[ "$workerpool_ready" == "1" ]] || fail "WorkerPool never became Ready"

log "waiting for llama-completion to become Ready (up to 10 minutes -- downloading the model)"
run_kubectl -n "$NS" rollout status deployment/llama-completion --timeout=600s \
  || fail "llama-completion never became Ready -- check 'kubectl -n $NS logs deployment/llama-completion -c fetch-model' and '... -c llama-server'"

log "waiting for crash-ledger to become Ready (up to 3 minutes)"
run_kubectl -n "$NS" rollout status deployment/crash-ledger --timeout=180s \
  || fail "crash-ledger never became Ready -- check 'kubectl -n $NS logs deployment/crash-ledger'"

log "applying the kagent ModelConfig, Harnesses, and Agents (chat-agent, reviewer-agent)"
run_kubectl apply -f "$WORKDIR/manifests/20-modelconfig.yaml"
run_kubectl apply -f "$WORKDIR/manifests/30-harnesses.yaml"
run_kubectl apply -f "$WORKDIR/manifests/40-agents.yaml"

log "waiting for both Agents to become Ready (up to 5 minutes each -- kagent builds each one's golden snapshot)"
for agent in chat-agent reviewer-agent; do
  run_kubectl -n "$NS" wait --for=condition=Ready "agent/$agent" --timeout=300s \
    || fail "Agent $agent never became Ready -- see 'kubectl -n $NS describe agent $agent' and 'kubectl -n kagent logs deployment/kagent-controller'"
done

log "deploying checkpointd: PostgreSQL event log, then two replicas"
run_kubectl apply -f "$WORKDIR/manifests/50-postgres.yaml"
run_kubectl -n "$NS" rollout status statefulset/postgres --timeout=180s \
  || fail "postgres never became Ready -- check 'kubectl -n $NS logs statefulset/postgres'"
run_kubectl apply -f "$WORKDIR/manifests/55-checkpointd-configmap.yaml"
run_kubectl apply -f "$WORKDIR/manifests/60-checkpointd-server.yaml"
run_kubectl -n "$NS" rollout status statefulset/checkpointd-server --timeout=300s \
  || fail "checkpointd-server never became Ready -- check 'kubectl -n $NS logs statefulset/checkpointd-server'"

log "waiting for checkpointd to discover both Agents (up to 3 minutes)"
discovered=0
for _ in $(seq 1 90); do
  if run_kubectl -n "$NS" logs statefulset/checkpointd-server 2>/dev/null | grep -q 'found 2 agent(s)'; then
    discovered=1
    break
  fi
  sleep 2
done
[[ "$discovered" == "1" ]] || fail "checkpointd never discovered both Agents -- see 'kubectl -n $NS logs statefulset/checkpointd-server'"

log "PASS -- chat-agent and reviewer-agent run as kagent Agents under checkpointd. Next: examples/kagent-agent-crash-demo/demo.sh"
