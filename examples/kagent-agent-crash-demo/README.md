# Demo: the agent-crash demo, managed by kagent and run by checkpointd

- Prerequisites: `docker` (with buildx), `kind`, `kubectl`, `go`, `git`, `make`, `jq`, `envsubst`, `curl`. `helm` is downloaded for the run if it isn't on `PATH`.

This is [`../agent-crash-demo`](../agent-crash-demo) rebuilt on [kagent](https://github.com/kagent-dev/kagent), with checkpointd running underneath it (see [the kagent integration](../../docs/kagent-integration.md)):

- The same two agents (`chat-agent` + `reviewer-agent`), the same stateless [llama.cpp](https://github.com/ggml-org/llama.cpp) completion server, and the same `crash-ledger` that limits `chat-agent` to at most one self-crash per turn.
- The agents are plain a2a-go `AgentExecutor`s served through checkpointd's harness (`harness/kagentharness`), and they are deployed with kagent's own resources: a BYO `Harness` whose `delegationURL` names checkpointd with `delegationSnapshotScope: Full`, a `ModelConfig`, and an `Agent` each. See [`./manifests`](./manifests).
- The external client talks to kagent's A2A gateway at `/agents/kagent-agent-crash-demo/chat-agent`, which forwards to checkpointd. `chat-agent` addresses `reviewer-agent` by the card the gateway serves, and checkpointd relays that call as a hop.
- checkpointd runs as two replicas on a PostgreSQL event log of its own, and it publishes each committed turn to kagent's TaskStore, so GetTask and kagent's UI show the conversation.
- kagent is built and installed from the [`third-party/kagent`](../../third-party/kagent) submodule, so local kagent patches are part of every run.
- Nothing in the cluster uses a service outside it. The agents and kagent's default ModelConfig ([`./kagent-values.yaml`](./kagent-values.yaml)) both use the in-cluster llama.cpp server, so no model provider API key is needed. Setup itself still downloads images, Go modules, helm, and the model weights.

checkpointd checkpoints `chat-agent` with its process memory after every turn and when it asks `reviewer-agent`, so:

- every reply's conversation log carries every earlier turn, and
- a turn in which `chat-agent` crashed is retried from its last checkpoint, so `demo.sh` still gets the reply.

Start a kind cluster with kagent, Agent Substrate, checkpointd, and both demo agents deployed:

> NOTE: the demo downloads Qwen3 1.7B quantized by Unsloth (867MB): https://huggingface.co/unsloth/Qwen3-1.7B-GGUF/blob/main/Qwen3-1.7B-Q3_K_S.gguf

```sh
./examples/kagent-agent-crash-demo/setup.sh
```

Chat with `chat-agent` through kagent's A2A gateway; the script reports each self-crash it sees in the worker pods' logs:

```sh
./examples/kagent-agent-crash-demo/demo.sh
```

Or chat with `chat-agent` in kagent's Web UI: the script serves the UI on the address you give and keeps reporting each self-crash in the terminal. Open `http://localhost:8080` in a browser, pick `chat-agent` in the `kagent-agent-crash-demo` namespace, and chat. kagent's gateway sends each of the UI's messages to checkpointd as a plain message, so a reply shows up whole once its turn ends, with no streamed progress.

```sh
./examples/kagent-agent-crash-demo/demo.sh --address=localhost:8080
```

`--address` takes `HOST:PORT`, and `HOST` is what `kubectl port-forward --address` accepts, such as `localhost`, or `0.0.0.0` to serve other machines too.

When you're done, tear the cluster down.

```sh
./examples/kagent-agent-crash-demo/cleanup.sh
```

See [`../../docs/kagent-deployment.md`](../../docs/kagent-deployment.md) for each step done by hand.

## Differences from `../agent-crash-demo`

- **Agent runtime.** Each agent calls `kagentapp.Serve` ([`./internal/kagentapp`](./internal/kagentapp)), which reads kagent's runtime configuration and serves the agent's `AgentExecutor` through checkpointd's harness with `kagentharness.ServeExecutor`, instead of kagent's `app.New`. Each agent first reports a submitted task, as kagent's runtime expects.
- **Agent-to-agent call.** `chat-agent` resolves `reviewer-agent`'s card from kagent's gateway instead of from checkpointd, and passes `harness.WithGatewayTransport(execCtx)` instead of `harness.WithTransport(execCtx)`, so checkpointd still relays the call as a hop.
- **Crash.** a2a-go v2.6, which kagent uses, recovers a panic inside an executor and only fails the task. `chat-agent` therefore panics on its own goroutine, so the process really dies as it does in the original demo.
- **Egress.** kagent builds each actor's egress allowlist from the URLs in its configuration, such as its `ModelConfig`, and has no field for other destinations. `crash-ledger` therefore also forwards every non-ledger request to llama.cpp, and the `ModelConfig` points at `crash-ledger`, so one allowed origin covers both. kagent's submodule allows only the base URL of this OpenAI-compatible `ModelConfig`, not `api.openai.com`.
- **Session continuation.** The client continues the conversation with the task and context IDs kagent returns.
