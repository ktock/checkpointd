// Copyright 2026 Google LLC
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

package main

import (
	"context"
	"strings"
	"testing"

	config "github.com/ktock/checkpointd/internal/config/checkpointd"
	"github.com/ktock/checkpointd/internal/harness/substrate"
)

// TestNewController_DuplicateSubstrateIDFails is the regression test for
// registry.substrate having two entries claiming the same id in checkpointd's
// own static config.
func TestNewController_DuplicateSubstrateIDFails(t *testing.T) {
	cfg := &config.Config{
		Registry: config.RegistryConfig{
			Substrate: []config.SubstrateHarnessConfig{
				{ID: "dup-agent", Namespace: "ns", Template: "template-a"},
				{ID: "dup-agent", Namespace: "ns", Template: "template-b"},
			},
		},
	}
	_, _, _, err := newController(context.Background(), cfg, substrate.ControlAPIOptions{})
	if err == nil {
		t.Fatal("newController err = nil, want an error for a duplicated registry.substrate id")
	}
	if !strings.Contains(err.Error(), "dup-agent") {
		t.Errorf("newController err = %q, want it to name the duplicated id %q", err, "dup-agent")
	}
}
