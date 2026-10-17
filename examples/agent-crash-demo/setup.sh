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

# Sets up a kind cluster with Agent Substrate, checkpointd (single,
# SQLite-backed instance), and both demo agents (chat-agent, reviewer-agent)
# deployed and discovered.
#
# Assumes: docker, kind, kubectl, go, git, and envsubst are installed and working.
#
# Usage: examples/agent-crash-demo/setup.sh
#
# Env overrides:
#   KIND_CLUSTER_NAME   kind cluster to create (default: checkpointd-agent-crash-demo)
#   KIND_WORKER_NODES   Worker nodes alongside the one control-plane (default: 1)
#   SUBSTRATE_REPO      Agent Substrate git remote to clone (default: kagent's Substrate fork, which checkpointd is built against)
#   SUBSTRATE_BRANCH    Branch or tag to clone (default: v0.5.0-alpha2)
#   SUBSTRATE_COMMIT    Commit to check out (default: pinned)
#   ATE_INSTALL_ROLLOUT_TIMEOUT  Per-component `kubectl rollout status` timeout (default: 180s)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
K8S_DIR="$SCRIPT_DIR/manifests"
cd "$REPO_ROOT"

log() { echo "[agent-crash-demo setup] $*" >&2; }
fail() { echo "[agent-crash-demo setup] FAIL: $*" >&2; exit 1; }
source "$REPO_ROOT/script/lib/ate-templates.sh"

NS="checkpointd-agent-crash-demo"
IMAGE_TAG="dev"

KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-checkpointd-agent-crash-demo}"
export KIND_CLUSTER_NAME
KIND_WORKER_NODES="${KIND_WORKER_NODES:-1}"
export KIND_WORKER_NODES
KUBECTL_CONTEXT="kind-${KIND_CLUSTER_NAME}"
run_kubectl() { kubectl --context "$KUBECTL_CONTEXT" "$@"; }

SUBSTRATE_REPO="${SUBSTRATE_REPO:-https://github.com/kagent-dev/substrate}"
SUBSTRATE_BRANCH="${SUBSTRATE_BRANCH:-v1.0.0}"
SUBSTRATE_COMMIT="${SUBSTRATE_COMMIT:-563df06f6be751c101539986896c17c55aa22a9d}"
ATE_INSTALL_ROLLOUT_TIMEOUT="${ATE_INSTALL_ROLLOUT_TIMEOUT:-180s}"
export ATE_INSTALL_ROLLOUT_TIMEOUT
# kagent's Substrate fork requires choosing an egress credential provider, and no actor here injects credentials.
if [[ -z "${ATE_CREDENTIAL_PROVIDER:-}" ]]; then
  ATE_CREDENTIAL_PROVIDER='{"enabled":false}'
fi
export ATE_CREDENTIAL_PROVIDER

log "checking docker, kind, kubectl, go, git, envsubst, jq"
command -v docker >/dev/null 2>&1 || fail "docker not found on PATH"
docker info >/dev/null 2>&1 || fail "docker is installed but not usable (daemon not reachable) -- please fix docker first"
command -v kind >/dev/null 2>&1 || fail "kind not found on PATH"
command -v kubectl >/dev/null 2>&1 || fail "kubectl not found on PATH"
command -v go >/dev/null 2>&1 || fail "go not found on PATH"
command -v git >/dev/null 2>&1 || fail "git not found on PATH"
command -v envsubst >/dev/null 2>&1 || fail "envsubst not found on PATH (part of gettext-base, used to render manifests)"
command -v jq >/dev/null 2>&1 || fail "jq not found on PATH (used to parse kubectl-ate JSON output)"

SUBSTRATE_DIR="$(mktemp -d -t checkpointd-agent-crash-demo-substrate.XXXXXXXX)"
WORKDIR="$(mktemp -d -t checkpointd-agent-crash-demo-manifests.XXXXXXXX)"
cleanup() {
  rm -rf "$SUBSTRATE_DIR" "$WORKDIR"
}
trap cleanup EXIT

log "cloning $SUBSTRATE_REPO@$SUBSTRATE_BRANCH into $SUBSTRATE_DIR"
git clone --branch "$SUBSTRATE_BRANCH" --single-branch --quiet "$SUBSTRATE_REPO" "$SUBSTRATE_DIR" >&2 \
  || fail "could not clone $SUBSTRATE_REPO@$SUBSTRATE_BRANCH"
git -C "$SUBSTRATE_DIR" checkout --quiet "$SUBSTRATE_COMMIT" \
  || fail "commit $SUBSTRATE_COMMIT not found on $SUBSTRATE_REPO@$SUBSTRATE_BRANCH"

# ActorTemplates are Control API objects rather than Kubernetes CRDs, so kubectl-ate creates them.
KUBECTL_ATE_BIN="$SUBSTRATE_DIR/bin/kubectl-ate"
log "building kubectl-ate"
(cd "$SUBSTRATE_DIR" && go build -o "$KUBECTL_ATE_BIN" ./cmd/kubectl-ate) \
  || fail "could not build kubectl-ate from $SUBSTRATE_DIR"

log "creating kind cluster '$KIND_CLUSTER_NAME' ($KIND_WORKER_NODES worker node(s)) and its own registry"
# create-kind-cluster.sh prints this cluster's own registry address as its sole stdout line.
REGISTRY="$(KIND_BIN="$SUBSTRATE_DIR/hack/kind.sh" SUBSTRATE_DIR="$SUBSTRATE_DIR" \
  "$REPO_ROOT/script/lib/create-kind-cluster.sh")" || fail "kind cluster creation failed"

log "checking the image registry ($REGISTRY) is reachable from this host"
if ! curl -fsS "http://$REGISTRY/v2/_catalog" >/dev/null 2>&1; then
  fail "can't reach http://$REGISTRY/v2/_catalog right after creating the cluster -- the 'kind with local registry' setup didn't come up as expected"
fi

log "installing Agent Substrate (ate-system, atenet) -- this is the slow part (rollout timeout: $ATE_INSTALL_ROLLOUT_TIMEOUT)"
# The release's published images are installed; checkpointd manages actors as a bootstrap owner and reaches them through atenet-router.
ate_installed=0
for attempt in 1 2 3; do
  if (cd "$SUBSTRATE_DIR" && NO_DEV_ENV=true \
    ATE_API_AUTHZ_BOOTSTRAP_OWNERS="system:serviceaccount:ate-system:ate-client,system:serviceaccount:$NS:checkpointd-server" \
    ATE_INGRESS_ALLOWED_SPIFFE_IDS="spiffe://cluster.local/ns/$NS/sa/checkpointd-server" \
    go run ./cmd/ate-setup --kind --rollout-timeout "$ATE_INSTALL_ROLLOUT_TIMEOUT" \
      --image-repo ghcr.io/kagent-dev/substrate --image-tag "$SUBSTRATE_BRANCH" \
      deploy ate-system --sandbox-classes=gvisor); then
    ate_installed=1
    break
  fi
  log "Agent Substrate install attempt $attempt/3 failed -- retrying"
  sleep 5
done
[[ "$ate_installed" == "1" ]] || fail "Agent Substrate install failed after 3 attempts"

ATEOM_IMAGE="ghcr.io/kagent-dev/substrate/ateworker-gvisor:$SUBSTRATE_BRANCH"
log "  using ateomImage: $ATEOM_IMAGE"

build_and_push() {
  local dockerfile=$1 target=$2 name=$3
  local ref="$REGISTRY/checkpointd-agent-crash-demo-$name:$IMAGE_TAG"
  log "  building $name ($target)"
  # A failed build must fail explicitly because set -e does not apply inside command substitutions.
  docker build --target "$target" -f "$dockerfile" -t "$ref" "$REPO_ROOT" >&2 || fail "docker build of $name failed"
  log "  pushing $name"
  local digest
  digest="$(docker push "$ref" 2>&1 | tee >(cat >&2) | grep -oE 'digest: sha256:[0-9a-f]+' | awk '{print $2}')"
  [[ -n "$digest" ]] || fail "could not determine pushed digest for $ref"
  echo "$REGISTRY/checkpointd-agent-crash-demo-$name@$digest"
}
log "building and pushing images (tag: $IMAGE_TAG)"
CHECKPOINTD_IMAGE="$(build_and_push "$REPO_ROOT/cmd/Dockerfile" checkpointd checkpointd)"
CHAT_AGENT_IMAGE="$(build_and_push "$SCRIPT_DIR/agents.Dockerfile" chat-agent chat-agent)"
REVIEWER_AGENT_IMAGE="$(build_and_push "$SCRIPT_DIR/agents.Dockerfile" reviewer-agent reviewer-agent)"
CRASH_LEDGER_IMAGE="$(build_and_push "$SCRIPT_DIR/agents.Dockerfile" crash-ledger crash-ledger)"

log "rendering manifests"
export CHECKPOINTD_IMAGE ATEOM_IMAGE CHAT_AGENT_IMAGE REVIEWER_AGENT_IMAGE CRASH_LEDGER_IMAGE
render_vars='${CHECKPOINTD_IMAGE} ${ATEOM_IMAGE} ${CHAT_AGENT_IMAGE} ${REVIEWER_AGENT_IMAGE} ${CRASH_LEDGER_IMAGE}'
for f in "$K8S_DIR"/*.yaml; do
  envsubst "$render_vars" < "$f" > "$WORKDIR/$(basename "$f")"
done

run_kubectl apply -f "$WORKDIR/00-namespace.yaml"
run_kubectl apply -f "$WORKDIR/10-workerpool.yaml"
run_kubectl apply -f "$WORKDIR/05-llama-completion.yaml"
run_kubectl apply -f "$WORKDIR/07-crash-ledger.yaml"

log "waiting for the WorkerPool to report Ready (up to 5 minutes)"
workerpool_ready=0
for _ in $(seq 1 150); do
  ready="$(run_kubectl -n "$NS" get workerpool checkpointd-agent-crash-demo-harness -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
  want="$(run_kubectl -n "$NS" get workerpool checkpointd-agent-crash-demo-harness -o jsonpath='{.spec.replicas}' 2>/dev/null || true)"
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

# Created before checkpointd-server, so its first synchronous discovery pass finds both agents immediately.
log "creating ActorTemplates (chat-agent, reviewer-agent) -- before checkpointd-server"
ate_create_actor_templates "$KUBECTL_ATE_BIN" "$KUBECTL_CONTEXT" "$WORKDIR/20-actortemplate-chat-agent.yaml"
ate_create_actor_templates "$KUBECTL_ATE_BIN" "$KUBECTL_CONTEXT" "$WORKDIR/21-actortemplate-reviewer-agent.yaml"
log "waiting for both ActorTemplates to build their golden snapshots (up to 3 minutes each)"
ate_wait_actor_template_golden "$KUBECTL_ATE_BIN" "$KUBECTL_CONTEXT" "$NS" chat-agent-template 180
ate_wait_actor_template_golden "$KUBECTL_ATE_BIN" "$KUBECTL_CONTEXT" "$NS" reviewer-agent-template 180

log "applying checkpointd-server (ConfigMap + single-instance StatefulSet, SQLite-backed)"
run_kubectl apply -f "$WORKDIR/85-checkpointd-configmap.yaml"
run_kubectl apply -f "$WORKDIR/90-checkpointd-server.yaml"

log "waiting for checkpointd-server to discover both agents (readinessProbe, up to 3 minutes)"
run_kubectl -n "$NS" rollout status statefulset/checkpointd-server --timeout=180s \
  || fail "checkpointd-server's readinessProbe never passed -- see 'kubectl -n $NS logs statefulset/checkpointd-server', and 'kubectl ate get actor-templates -a $NS' (needs the kubectl-ate plugin)"

log "PASS -- chat-agent and reviewer-agent are deployed and discovered. Next: examples/agent-crash-demo/demo.sh"
