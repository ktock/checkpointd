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

package harness

import (
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
)

// TestGatewayAgentID confirms the agent ID comes from the path kagent's gateway serves the agent at.
func TestGatewayAgentID(t *testing.T) {
	for url, want := range map[string]string{
		"http://kagent-controller.kagent.svc:8083/agents/demo/reviewer-agent":  "demo/reviewer-agent",
		"http://kagent-controller.kagent.svc:8083/agents/demo/reviewer-agent/": "demo/reviewer-agent",
	} {
		got, err := gatewayAgentID(&a2a.AgentInterface{URL: url})
		if err != nil || got != want {
			t.Errorf("gatewayAgentID(%q) = %q, %v, want %q", url, got, err, want)
		}
	}
	if _, err := gatewayAgentID(&a2a.AgentInterface{URL: "http://example.com/other"}); err == nil {
		t.Error("gatewayAgentID accepted a URL outside /agents/")
	}
}
