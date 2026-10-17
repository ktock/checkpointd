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

# Builds the two examples/kagent-agent-crash-demo agents as kagent BYO Harness images, plus the crash ledger Deployment they call.
# The agents link the kagent Go module from the third-party/kagent submodule, so local kagent patches are built in,
# and checkpointd's harness from this repository.
#
# Build context: repository root.
#   docker build --target chat-agent -f examples/kagent-agent-crash-demo/agents.Dockerfile -t <ref> . && docker push <ref>
#   docker build --target reviewer-agent -f examples/kagent-agent-crash-demo/agents.Dockerfile -t <ref> . && docker push <ref>
#   docker build --target crash-ledger -f examples/kagent-agent-crash-demo/agents.Dockerfile -t <ref> . && docker push <ref>

FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod go.sum ./
COPY third-party/kagent/go/go.mod third-party/kagent/go/go.sum third-party/kagent/go/
COPY examples/kagent-agent-crash-demo/go.mod examples/kagent-agent-crash-demo/go.sum examples/kagent-agent-crash-demo/
WORKDIR /src/examples/kagent-agent-crash-demo
RUN go mod download
WORKDIR /src
COPY harness harness
COPY internal internal
COPY proto proto
COPY third-party/kagent/go third-party/kagent/go
COPY examples/kagent-agent-crash-demo examples/kagent-agent-crash-demo
WORKDIR /src/examples/kagent-agent-crash-demo
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/chat-agent ./chat-agent
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/reviewer-agent ./reviewer-agent
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/crash-ledger ./crash-ledger

# chat-agent: the agent that deliberately crashes itself on roughly half the turns, at most once per turn.
FROM debian:stable-slim AS chat-agent
COPY --from=build /out/chat-agent /app/chat-agent
# kagent's runtime materializes its compiled configuration here before serving.
RUN mkdir -p /config
ENTRYPOINT ["/app/chat-agent"]

# reviewer-agent: chat-agent's nested SendMessage target -- never crashes itself.
FROM debian:stable-slim AS reviewer-agent
COPY --from=build /out/reviewer-agent /app/reviewer-agent
RUN mkdir -p /config
ENTRYPOINT ["/app/reviewer-agent"]

# crash-ledger: remembers which turns chat-agent has already crashed on, and forwards everything else to llama.cpp.
FROM debian:stable-slim AS crash-ledger
COPY --from=build /out/crash-ledger /app/crash-ledger
EXPOSE 8080
ENTRYPOINT ["/app/crash-ledger"]
