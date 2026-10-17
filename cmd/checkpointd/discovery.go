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
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	"github.com/ktock/checkpointd/internal/ate"
	config "github.com/ktock/checkpointd/internal/config/checkpointd"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/harness/substrate"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"gopkg.in/yaml.v3"
)

const (
	// checkpointdAgentEnv being true allows this template to be a target of
	// checkpointd's agent discovery. Default is false.
	checkpointdAgentEnv = "CHECKPOINTD_AGENT"

	// checkpointdAgentIDEnv optionally overrides the agent's ID. ActorTemplate's
	// own name is used when unset.
	checkpointdAgentIDEnv = "CHECKPOINTD_AGENT_ID"

	// checkpointdAgentCardEnv carries this agent's config.AgentCardConfig
	// in JSON or YAML. An actor that allows discovery (checkpointdAgentEnv) but
	// omits this or malformed is logged and skipped entirely.
	checkpointdAgentCardEnv = "CHECKPOINTD_AGENT_CARD"

	// checkpointdEgressPolicyEnv optionally carries the egress policy rules every actor of this agent gets,
	// in Substrate's protojson shape as JSON or YAML, because Substrate denies all egress to an actor without a policy.
	checkpointdEgressPolicyEnv = "CHECKPOINTD_EGRESS_POLICY"

	// checkpointdHarnessPortEnv optionally overrides defaultHarnessPort with the
	// port this agent's own HarnessService actually listens on.
	checkpointdHarnessPortEnv = "CHECKPOINTD_HARNESS_PORT"

	// defaultHarnessPort is used when checkpointdHarnessPortEnv is unset.
	defaultHarnessPort = 80
)

// templateLister lists the ActorTemplates in an atespace, or in all atespaces when it is empty.
type templateLister interface {
	ListActorTemplates(ctx context.Context, atespace string) ([]*ateapipb.ActorTemplate, error)
}

// newDiscoveryClient builds the Control API client discoverAgents lists ActorTemplates through.
func newDiscoveryClient(endpoint string, ctrlOpts substrate.ControlAPIOptions) (*ate.TemplateLister, error) {
	return substrate.NewTemplateLister(endpoint, ctrlOpts)
}

// discoverAgents lists every ActorTemplate in atespace (every atespace when it is empty) and returns the harness.Harness
// set, per-agent AgentCard content checkpointd needs, and the raw
// ActorTemplate names the Control API reported.
func discoverAgents(ctx context.Context, lister templateLister, atespace, endpoint string, ctrlOpts substrate.ControlAPIOptions) (map[string]harness.Harness, map[string]*config.AgentCardConfig, []string, error) {
	templates, err := lister.ListActorTemplates(ctx, atespace)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("listing ActorTemplates: %w", err)
	}
	var names []string
	for _, t := range templates {
		names = append(names, t.GetMetadata().GetAtespace()+"/"+t.GetMetadata().GetName())
	}
	harnesses, cards := agentsFromTemplates(templates, endpoint, ctrlOpts)
	return harnesses, cards, names, nil
}

func agentsFromTemplates(templates []*ateapipb.ActorTemplate, endpoint string, ctrlOpts substrate.ControlAPIOptions) (map[string]harness.Harness, map[string]*config.AgentCardConfig) {
	harnesses := make(map[string]harness.Harness)
	cards := make(map[string]*config.AgentCardConfig)
	for i := range templates {
		tmpl := templates[i]
		env, ok := checkpointdAgentEnvVars(tmpl)
		if !ok {
			continue
		}

		id := env[checkpointdAgentIDEnv]
		if id == "" {
			id = tmpl.GetMetadata().GetName()
		}
		if id == "" {
			utils.Infof("discovery: ActorTemplate in atespace %q has no name and no %s override, skipping", tmpl.GetMetadata().GetAtespace(), checkpointdAgentIDEnv)
			continue
		}
		if _, dup := harnesses[id]; dup {
			utils.Infof("discovery: agent %q already discovered from another ActorTemplate, skipping duplicate", id)
			continue
		}

		raw := env[checkpointdAgentCardEnv]
		if raw == "" {
			utils.Infof("discovery: agent %q has no %s, skipping (agent_card is required)", id, checkpointdAgentCardEnv)
			continue
		}
		card, err := parseAgentCardEnv(raw)
		if err != nil {
			utils.Infof("discovery: agent %q: parsing %s: %v", id, checkpointdAgentCardEnv, err)
			continue
		}

		port := defaultHarnessPort
		if raw, ok := env[checkpointdHarnessPortEnv]; ok {
			p, err := strconv.Atoi(raw)
			if err != nil || p <= 0 {
				utils.Infof("discovery: agent %q has invalid %s %q, skipping", id, checkpointdHarnessPortEnv, raw)
				continue
			} else {
				port = p
			}
		}

		var policy *ateapipb.EgressPolicy
		if raw, ok := env[checkpointdEgressPolicyEnv]; ok && raw != "" {
			if policy, err = ate.ParseEgressPolicy([]byte(raw)); err != nil {
				utils.Infof("discovery: agent %q has an invalid %s: %v", id, checkpointdEgressPolicyEnv, err)
				continue
			}
		}
		h, err := substrate.NewForTemplate(id, tmpl, port, policy, endpoint, ctrlOpts)
		if err != nil {
			utils.Infof("discovery: agent %q: %v", id, err)
			continue
		}
		harnesses[id] = h
		cards[id] = card
	}
	return harnesses, cards
}

func parseAgentCardEnv(raw string) (*config.AgentCardConfig, error) {
	var card config.AgentCardConfig
	jsonErr := json.Unmarshal([]byte(raw), &card)
	if jsonErr == nil {
		return &card, nil
	}
	if yamlErr := yaml.Unmarshal([]byte(raw), &card); yamlErr == nil {
		return &card, nil
	}
	return nil, fmt.Errorf("not valid JSON (%w) or YAML", jsonErr)
}

// checkpointdAgentEnvVars returns the env vars of tmpl's first container that
// sets checkpointdAgentEnv to "true".
func checkpointdAgentEnvVars(tmpl *ateapipb.ActorTemplate) (map[string]string, bool) {
	for _, c := range tmpl.GetContainers() {
		env := make(map[string]string, len(c.GetEnv()))
		for _, e := range c.GetEnv() {
			env[e.GetName()] = e.GetValue()
		}
		if env[checkpointdAgentEnv] == "true" {
			return env, true
		}
	}
	return nil, false
}

// discoveryState remembers the most recently applied agent set, so
// discoverAndApply only logs when the harness set actually changes.
type discoveryState struct {
	lastAgentIDs []string
}

// changed reports whether ids (sorted) differs from the last-seen set,
// updating state to ids either way.
func (s *discoveryState) changed(ids []string) bool {
	same := slices.Equal(ids, s.lastAgentIDs)
	s.lastAgentIDs = ids
	return !same
}

// discoverFunc finds the current agent set: each agent's harness and card, plus the names of what it looked at, for logging.
type discoverFunc func(ctx context.Context) (map[string]harness.Harness, map[string]*config.AgentCardConfig, []string, error)

// templateDiscovery discovers agents from the ActorTemplates in atespace, or in every atespace when it is empty.
func templateDiscovery(lister templateLister, atespace, endpoint string, ctrlOpts substrate.ControlAPIOptions) discoverFunc {
	return func(ctx context.Context) (map[string]harness.Harness, map[string]*config.AgentCardConfig, []string, error) {
		return discoverAgents(ctx, lister, atespace, endpoint, ctrlOpts)
	}
}

// discoveryChain keeps the agent set current by running every registered discovery, both periodically and on demand.
// checkpointd creates it at startup and registers the discoveries its flags select.
type discoveryChain struct {
	discoveries []discoverFunc
	reg         *controller.Registry
	// cards holds the cards of the agents the last pass found.
	cards *agentCardStore

	mu    sync.Mutex
	state discoveryState
	// passes counts finished passes.
	passes atomic.Uint64
}

// newDiscoveryChain creates a chain with no discoveries, which applies each pass to reg.
func newDiscoveryChain(reg *controller.Registry) *discoveryChain {
	d := &discoveryChain{reg: reg, cards: newAgentCardStore(nil)}
	d.cards.rediscover = d.refresh
	return d
}

// register adds discover to the discoveries each pass runs.
func (d *discoveryChain) register(discover discoverFunc) {
	d.discoveries = append(d.discoveries, discover)
}

// empty reports whether no discovery is registered, in which case the agents come from the config file.
func (d *discoveryChain) empty() bool {
	return len(d.discoveries) == 0
}

// pass runs one discovery pass.
func (d *discoveryChain) pass(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	defer d.passes.Add(1)
	return d.apply(ctx)
}

// refresh returns once a pass that started after the call has finished, so concurrent callers share one pass.
func (d *discoveryChain) refresh(ctx context.Context) error {
	// A pass already running at the call finishes as seen+1, and may have looked before what the caller wants found existed.
	seen := d.passes.Load()
	d.mu.Lock()
	defer d.mu.Unlock()
	// Passes run one at a time, so the pass that finished as seen+2 started after the call, and the caller can share it.
	if d.passes.Load() >= seen+2 {
		return nil
	}
	defer d.passes.Add(1)
	return d.apply(ctx)
}

// apply runs every discovery and replaces the agent set with what they found together.
// A failed discovery keeps the previous agent set, and an agent ID found twice keeps the first discovery's agent.
// It only logs when the discovered agent set differs from the last one.
func (d *discoveryChain) apply(ctx context.Context) error {
	harnesses := make(map[string]harness.Harness)
	cards := make(map[string]*config.AgentCardConfig)
	var names []string
	for _, discover := range d.discoveries {
		found, foundCards, looked, err := discover(ctx)
		if err != nil {
			return err
		}
		names = append(names, looked...)
		for id, h := range found {
			if _, dup := harnesses[id]; dup {
				utils.Infof("discovery: agent %q already discovered by another discovery, skipping duplicate", id)
				continue
			}
			harnesses[id] = h
		}
		for id, card := range foundCards {
			if _, dup := cards[id]; !dup {
				cards[id] = card
			}
		}
	}
	if err := d.reg.Replace(harnesses, ""); err != nil {
		return err
	}
	d.cards.store(cards)

	// A harness of one of an agent's revisions is no agent of its own.
	agentIDs := make([]string, 0, len(harnesses))
	for id := range harnesses {
		if !strings.Contains(id, "@") {
			agentIDs = append(agentIDs, id)
		}
	}
	sort.Strings(agentIDs)

	if d.state.changed(agentIDs) {
		utils.Infof("discovery: looked at %d candidate(s): %v", len(names), names)
		utils.Infof("discovery: found %d agent(s): %v", len(agentIDs), agentIDs)
	}
	return nil
}

// run runs a pass every interval until ctx ends.
func (d *discoveryChain) run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.pass(ctx); err != nil {
				utils.Infof("discovery: %v, keeping previous agent set", err)
			}
		}
	}
}
