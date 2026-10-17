// Copyright 2026 checkpointd authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package kagentapp serves an a2a-go AgentExecutor through checkpointd's harness as a delegated kagent BYO runtime.
package kagentapp

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/kagent-dev/kagent/go/adk/pkg/config"
	"github.com/kagent-dev/kagent/go/pkg/logging"
	"github.com/ktock/checkpointd/harness"
	"github.com/ktock/checkpointd/harness/kagentharness"
)

// configDir is where kagent's compiled runtime configuration is materialized.
const configDir = "/config"

// gatewayURL is the base URL of kagent's A2A gateway as kagent configured it, which the Agent's egress policy allows, set by Serve before any execution.
var gatewayURL string

// AgentCardURL returns the URL of the card kagent's gateway serves for the Agent namespace/name.
func AgentCardURL(agent string) string {
	return gatewayURL + "/agents/" + agent + "/.well-known/agent-card.json"
}

// Serve runs executor through checkpointd's harness on the port kagent configured until it stops.
func Serve(executor a2asrv.AgentExecutor) error {
	if err := config.MaterializeFromBootstrap(context.Background(), configDir); err != nil {
		return fmt.Errorf("materializing kagent config: %w", err)
	}
	compiled, err := config.LoadAgentConfig(configDir + "/config.json")
	if err != nil {
		return fmt.Errorf("loading kagent config: %w", err)
	}
	runtime := config.ProcessConfig(compiled)
	gatewayURL = strings.TrimRight(runtime.GetGatewayUrl(), "/")
	logger, err := logging.New(os.Stderr, cmp.Or(runtime.LogLevel, "info"))
	if err != nil {
		return fmt.Errorf("creating logger: %w", err)
	}
	slog.SetDefault(logger)
	return kagentharness.ServeExecutor(fmt.Sprint(cmp.Or(runtime.GetPort(), 80)), executor)
}

// ClientOptions returns the options for an A2A client that calls another Agent through the card kagent's gateway serves.
// The call goes through execCtx's durable transport, so checkpointd checkpoints this Agent while the other one answers.
func ClientOptions(execCtx *a2asrv.ExecutorContext) []a2aclient.FactoryOption {
	return []a2aclient.FactoryOption{a2aclient.WithDefaultsDisabled(), harness.WithGatewayTransport(execCtx)}
}
