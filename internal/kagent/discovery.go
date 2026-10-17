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

// Package kagent integrates checkpointd with kagent, which delegates its durable Agents to checkpointd.
package kagent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	config "github.com/ktock/checkpointd/internal/config/checkpointd"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/harness/substrate"
	runtimev1 "github.com/ktock/checkpointd/internal/kagent/runtimev1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	protolib "google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

const (
	// bootstrapEnv carries kagent's bootstrap descriptor, which names the revision of an ActorTemplate.
	bootstrapEnv = "KAGENT_BOOTSTRAP_JSON"

	// revisionShortLen is how many characters of a revision kagent appends to the Agent's name to name its ActorTemplate.
	revisionShortLen = 12

	// RevisionHeader carries the revision kagent pinned a Session to, which checkpointd runs the Session's first agent from.
	RevisionHeader = "x-kagent-revision"
)

// HarnessID returns the ID of the harness that runs agent from revision, which discovery registers while kagent keeps the revision's ActorTemplate.
func HarnessID(agent, revision string) string {
	if len(revision) > revisionShortLen {
		revision = revision[:revisionShortLen]
	}
	return agent + "@" + revision
}

// agentResource is kagent's Agent custom resource.
var agentResource = schema.GroupVersionResource{Group: "api.kagent.dev", Version: "v1alpha3", Resource: "agents"}

// harnessPort is the port kagent's runtimes serve checkpointd's harness on (see harness/kagentharness).
const harnessPort = 80

// agent is the part of a kagent Agent discovery needs.
type agent struct {
	namespace string
	name      string
	// revision is the Agent's latest successfully prepared revision, or empty before kagent prepared one.
	revision string
}

// id is the Agent's checkpointd agent ID, which matches kagent's gateway route /agents/{namespace}/{name}.
func (a agent) id() string {
	return a.namespace + "/" + a.name
}

// agentLister lists kagent Agents in namespace, or in every namespace when it is empty.
type agentLister interface {
	listAgents(ctx context.Context, namespace string) ([]agent, error)
}

// kubeAgentLister lists kagent Agents through the Kubernetes API.
type kubeAgentLister struct {
	client dynamic.Interface
}

func (l *kubeAgentLister) listAgents(ctx context.Context, namespace string) ([]agent, error) {
	// A list without a resource version is a consistent read, which clearing a release relies on, so it never sets one.
	list, err := l.client.Resource(agentResource).Namespace(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("listing kagent Agents: %w", err)
	}
	agents := make([]agent, 0, len(list.Items))
	for _, item := range list.Items {
		revision, _, _ := unstructured.NestedString(item.Object, "status", "latestSuccessfulRevision")
		agents = append(agents, agent{namespace: item.GetNamespace(), name: item.GetName(), revision: revision})
	}
	return agents, nil
}

// delegationClient asks kagent whether it delegates a revision to checkpointd.
type delegationClient interface {
	GetDelegatedRevision(ctx context.Context, in *runtimev1.DelegationServiceGetDelegatedRevisionRequest, opts ...grpc.CallOption) (*runtimev1.DelegationServiceGetDelegatedRevisionResponse, error)
}

// templateLister lists the ActorTemplates in an atespace.
type templateLister interface {
	ListActorTemplates(ctx context.Context, atespace string) ([]*ateapipb.ActorTemplate, error)
}

// Discovery discovers the kagent Agents delegated to checkpointd.
type Discovery struct {
	agents     agentLister
	templates  templateLister
	delegation delegationClient
	// namespace limits discovery to one namespace, or is empty for every namespace.
	namespace string
	endpoint  string
	ctrlOpts  substrate.ControlAPIOptions
	// close closes the clients NewDiscovery opened.
	close func() error
	// releases guards every discovered harness's starts against ActorTemplates kagent may delete.
	releases *Releases

	// mu guards policies.
	mu sync.Mutex
	// policies holds the egress policy kagent last gave each ActorTemplate's actors, which every harness of that ActorTemplate reads when it applies one.
	policies map[string]*ateapipb.EgressPolicy
}

// templateKey identifies an ActorTemplate across atespaces.
func templateKey(tmpl *ateapipb.ActorTemplate) string {
	return tmpl.GetMetadata().GetAtespace() + "/" + tmpl.GetMetadata().GetName()
}

// policy returns the egress policy the actors of the ActorTemplate key get now.
func (d *Discovery) policy(key string) *ateapipb.EgressPolicy {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.policies[key]
}

// setPolicy records policy as what the actors of the ActorTemplate key get, and reports whether it differs from what this replica gave them before.
// A replica that just started gave them nothing, so its first pass applies the policy to them as well.
func (d *Discovery) setPolicy(key string, policy *ateapipb.EgressPolicy) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.policies == nil {
		d.policies = make(map[string]*ateapipb.EgressPolicy)
	}
	old, ok := d.policies[key]
	d.policies[key] = policy
	return !ok || !protolib.Equal(old, policy)
}

// applyPolicy gives every actor recorded on tmpl the policy h now serves, so a running actor stops reaching a revoked destination within one discovery period.
// A failure only delays the policy until the next resume or change, so it is logged and the pass goes on.
func (d *Discovery) applyPolicy(ctx context.Context, h policyApplier, tmpl *ateapipb.ActorTemplate) {
	ref := &ateapipb.ObjectRef{Atespace: tmpl.GetMetadata().GetAtespace(), Name: tmpl.GetMetadata().GetName()}
	actors, err := d.releases.ActorsOn(ctx, ref)
	if err != nil {
		slog.Warn("discovery: listing actors to give a changed egress policy failed", "template", templateKey(tmpl), "error", err)
		return
	}
	for _, actor := range actors {
		// An actor not created yet, or deleted since, gets its policy when it starts, if ever.
		if err := h.ApplyEgressPolicy(ctx, actor); err != nil && !isNotFound(err) {
			slog.Warn("discovery: giving an actor its changed egress policy failed", "template", templateKey(tmpl), "actor", actor, "error", err)
		}
	}
}

// policyApplier gives an actor its harness's current egress policy.
type policyApplier interface {
	ApplyEgressPolicy(ctx context.Context, actorID string) error
}

// isNotFound reports whether err wraps a gRPC NotFound status anywhere in its chain.
func isNotFound(err error) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if s, ok := status.FromError(err); ok && s.Code() == codes.NotFound {
			return true
		}
	}
	return false
}

// Releases returns what answers kagent's question at ReleasePath for the Agents this Discovery serves.
func (d *Discovery) Releases() *Releases {
	return d.releases
}

// NewDiscovery creates a Discovery of the Agents in namespace, or in every namespace when it is empty.
// It reads kagent Agents with the pod's own service account, ActorTemplates through the Control API at endpoint, and each revision's delegation from kagent's gRPC API at kagentAddr.
// db records the ActorTemplates kagent was told it may delete, which no discovered harness starts an actor on.
func NewDiscovery(ctx context.Context, namespace, endpoint string, ctrlOpts substrate.ControlAPIOptions, db *sql.DB, kagentAddr, tokenFile string) (*Discovery, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("loading in-cluster Kubernetes config: %w", err)
	}
	client, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("building Kubernetes client: %w", err)
	}
	templates, err := substrate.NewTemplateLister(endpoint, ctrlOpts)
	if err != nil {
		return nil, fmt.Errorf("creating ActorTemplate lister: %w", err)
	}
	releases, err := NewReleases(ctx, db)
	if err != nil {
		templates.Close()
		return nil, err
	}
	conn, err := dialKagent(kagentAddr, tokenFile)
	if err != nil {
		templates.Close()
		return nil, err
	}
	closeAll := func() error {
		return errors.Join(templates.Close(), conn.Close())
	}
	return &Discovery{agents: &kubeAgentLister{client: client}, templates: templates, delegation: runtimev1.NewDelegationServiceClient(conn),
		namespace: namespace, endpoint: endpoint, ctrlOpts: ctrlOpts, close: closeAll, releases: releases}, nil
}

func (d *Discovery) Close() error {
	return d.close()
}

// Discover returns a harness and card for each delegated Agent, plus the IDs of every Agent it looked at.
func (d *Discovery) Discover(ctx context.Context) (map[string]harness.Harness, map[string]*config.AgentCardConfig, []string, error) {
	found, names, err := d.delegatedAgents(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	harnesses := make(map[string]harness.Harness)
	cards := make(map[string]*config.AgentCardConfig)
	for _, a := range found {
		// The harness tells the runtime which agent it is, which is the Agent's ID whichever revision runs it.
		h, err := substrate.NewForTemplate(a.agent, a.template, harnessPort, nil, d.endpoint, d.ctrlOpts)
		if err != nil {
			slog.Info("discovery: skipping kagent Agent", "agent", a.id, "error", err)
			continue
		}
		key := templateKey(a.template)
		// Every harness of an ActorTemplate, including one an earlier pass built that a running start still holds, reads its newest policy.
		h.SetEgressPolicySource(func() *ateapipb.EgressPolicy { return d.policy(key) })
		if d.setPolicy(key, a.egressPolicy) {
			d.applyPolicy(ctx, h, a.template)
		}
		h.SetTemplateUse(d.releases)
		harnesses[a.id] = h
		if a.card != nil {
			cards[a.id] = a.card
		}
	}
	if err := d.releases.Reconcile(ctx, d.rebuilt); err != nil {
		// A release kept too long only delays a rebuilt revision until a later pass, so discovery goes on.
		slog.Warn("discovery: lifting released ActorTemplates failed", "error", err)
	}
	return harnesses, cards, names, nil
}

// delegatedAgent is a kagent Agent delegated to checkpointd, with what checkpointd serves it from.
type delegatedAgent struct {
	// id is the harness's ID, which is agent for the latest revision and agent@revision for each kept one.
	id string
	// agent is the Agent's namespace/name ID.
	agent    string
	template *ateapipb.ActorTemplate
	card     *config.AgentCardConfig
	// egressPolicy is the egress policy kagent gives the revision's actors.
	egressPolicy *ateapipb.EgressPolicy
}

// delegatedAgents returns each Agent whose latest revision kagent delegates to checkpointd, plus the IDs of every Agent it looked at.
func (d *Discovery) delegatedAgents(ctx context.Context) ([]delegatedAgent, []string, error) {
	listed, err := d.agents.listAgents(ctx, d.namespace)
	if err != nil {
		return nil, nil, err
	}
	byNamespace := make(map[string][]*ateapipb.ActorTemplate)
	var found []delegatedAgent
	var names []string
	for _, a := range listed {
		names = append(names, a.id())
		if len(a.revision) < revisionShortLen {
			continue
		}
		if _, ok := byNamespace[a.namespace]; !ok {
			tmpls, err := d.templates.ListActorTemplates(ctx, a.namespace)
			if err != nil {
				return nil, nil, fmt.Errorf("listing ActorTemplates in atespace %q: %w", a.namespace, err)
			}
			byNamespace[a.namespace] = tmpls
		}
		tmpl := revisionTemplate(byNamespace[a.namespace], a.revision)
		if tmpl == nil {
			slog.Info("discovery: kagent Agent has no ActorTemplate for its revision yet, skipping", "agent", a.id(), "revision", a.revision)
			continue
		}
		latest, err := d.delegatedRevision(ctx, a, tmpl)
		if err != nil {
			return nil, nil, err
		}
		if latest == nil {
			continue
		}
		found = append(found, *latest)
		// A Session runs the revision kagent pinned it to, so every revision whose ActorTemplate kagent keeps gets a harness of its own.
		for _, revision := range agentTemplates(byNamespace[a.namespace], a.name) {
			kept, err := d.delegatedRevision(ctx, a, revision.template)
			if err != nil {
				return nil, nil, err
			}
			if kept != nil {
				kept.id, kept.card = HarnessID(a.id(), revision.short), nil
				found = append(found, *kept)
			}
		}
	}
	return found, names, nil
}

// delegatedRevision returns what checkpointd serves Agent a's revision with ActorTemplate tmpl from, or nil when kagent doesn't delegate it to checkpointd.
// It fails only when kagent can't answer, so a discovery pass never drops a delegated revision for a transient error.
func (d *Discovery) delegatedRevision(ctx context.Context, a agent, tmpl *ateapipb.ActorTemplate) (*delegatedAgent, error) {
	name := tmpl.GetMetadata().GetName()
	// An actor created without a golden snapshot would boot without the runtime's configuration.
	if tmpl.GetStatus().GetGoldenSnapshotStatus().GetGoldenTag() == nil {
		slog.Info("discovery: ActorTemplate has no golden snapshot yet, skipping", "agent", a.id(), "template", name)
		return nil, nil
	}
	if fidelity := tmpl.GetSnapshotConfig().GetPreferredFidelity(); !memoryFidelity(fidelity) {
		slog.Info("discovery: ActorTemplate does not take memory snapshots, so its Harness doesn't delegate it to checkpointd with delegationSnapshotScope: Full", "agent", a.id(), "template", name, "fidelity", fidelity.String())
		return nil, nil
	}
	revision, err := bootstrapRevision(tmpl)
	if err != nil {
		slog.Info("discovery: skipping ActorTemplate", "agent", a.id(), "template", name, "error", err)
		return nil, nil
	}
	resp, err := d.delegation.GetDelegatedRevision(ctx, &runtimev1.DelegationServiceGetDelegatedRevisionRequest{Revision: revision})
	if status.Code(err) == codes.PermissionDenied {
		// kagent refuses a revision it runs itself or delegates to another runtime.
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("asking kagent about revision %s of Agent %s: %w", revision, a.id(), err)
	}
	if resp.GetActorTemplateAtespace() != tmpl.GetMetadata().GetAtespace() || resp.GetActorTemplateName() != name {
		return nil, fmt.Errorf("kagent names ActorTemplate %s/%s for revision %s, not %s/%s", resp.GetActorTemplateAtespace(), resp.GetActorTemplateName(), revision, tmpl.GetMetadata().GetAtespace(), name)
	}
	// kagent is deleting the revision, so nothing new may run on it.
	if resp.GetDeleting() {
		slog.Info("discovery: kagent is deleting the revision, skipping", "agent", a.id(), "revision", revision)
		return nil, nil
	}
	policy := &ateapipb.EgressPolicy{}
	if err := protolib.Unmarshal(resp.GetEgressPolicy(), policy); err != nil {
		return nil, fmt.Errorf("decoding the egress policy of revision %s: %w", revision, err)
	}
	card, err := parseCard(resp.GetAgentCard())
	if err != nil {
		return nil, fmt.Errorf("decoding the agent card of revision %s: %w", revision, err)
	}
	return &delegatedAgent{id: a.id(), agent: a.id(), template: tmpl, card: card, egressPolicy: policy}, nil
}

// rebuilt reports whether kagent holds revision unmarked for deletion, which means it was rebuilt since checkpointd released its ActorTemplate.
// kagent reads its Postgres primary, so the answer sees every mark kagent made before.
func (d *Discovery) rebuilt(ctx context.Context, revision string) (bool, error) {
	resp, err := d.delegation.GetDelegatedRevision(ctx, &runtimev1.DelegationServiceGetDelegatedRevisionRequest{Revision: revision})
	if status.Code(err) == codes.PermissionDenied {
		// kagent deleted the revision, or it isn't delegated to checkpointd anymore, so the release stays.
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("asking kagent about released revision %s: %w", revision, err)
	}
	return !resp.GetDeleting(), nil
}

// bootstrapRevision returns the revision kagent's bootstrap descriptor in tmpl names.
func bootstrapRevision(tmpl *ateapipb.ActorTemplate) (string, error) {
	raw, ok := templateEnv(tmpl)[bootstrapEnv]
	if !ok {
		return "", fmt.Errorf("no %s", bootstrapEnv)
	}
	var descriptor struct {
		Revision string `json:"revision"`
	}
	if err := json.Unmarshal([]byte(raw), &descriptor); err != nil || descriptor.Revision == "" {
		return "", fmt.Errorf("%s names no revision: %v", bootstrapEnv, err)
	}
	return descriptor.Revision, nil
}

// revisionTemplateOf is one ActorTemplate of an Agent and the short revision kagent named it after.
type revisionTemplateOf struct {
	short    string
	template *ateapipb.ActorTemplate
}

// agentTemplates returns every ActorTemplate kagent created for one of agent's revisions.
func agentTemplates(templates []*ateapipb.ActorTemplate, agent string) []revisionTemplateOf {
	var out []revisionTemplateOf
	prefix := templateBase(agent) + "-"
	for _, tmpl := range templates {
		name := tmpl.GetMetadata().GetName()
		short, ok := strings.CutPrefix(name, prefix)
		if !ok || len(short) != revisionShortLen || strings.Contains(short, "-") {
			continue
		}
		out = append(out, revisionTemplateOf{short: short, template: tmpl})
	}
	return out
}

// memoryFidelity reports whether fidelity keeps process memory, which Substrate also does when it is unset.
func memoryFidelity(fidelity ateapipb.SnapshotFidelity) bool {
	return fidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY || fidelity == ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED
}

// revisionTemplate returns the ActorTemplate kagent created for revision, or nil if there is none yet.
func revisionTemplate(templates []*ateapipb.ActorTemplate, revision string) *ateapipb.ActorTemplate {
	suffix := "-" + revision[:revisionShortLen]
	for _, tmpl := range templates {
		if strings.HasSuffix(tmpl.GetMetadata().GetName(), suffix) {
			return tmpl
		}
	}
	return nil
}

// templateEnv returns the env vars of tmpl's first container.
func templateEnv(tmpl *ateapipb.ActorTemplate) map[string]string {
	env := make(map[string]string)
	if containers := tmpl.GetContainers(); len(containers) > 0 {
		for _, e := range containers[0].GetEnv() {
			env[e.GetName()] = e.GetValue()
		}
	}
	return env
}

// parseCard converts kagent's compiled AgentCard, in protobuf wire format, into the card config checkpointd serves.
func parseCard(raw []byte) (*config.AgentCardConfig, error) {
	wire := &a2apb.AgentCard{}
	if err := protolib.Unmarshal(raw, wire); err != nil {
		return nil, err
	}
	// Only the fields checkpointd serves are read, so a card a2a-go's stricter conversion rejects still serves its Agent.
	return &config.AgentCardConfig{
		Name:               wire.GetName(),
		Description:        wire.GetDescription(),
		Version:            wire.GetVersion(),
		DefaultInputModes:  wire.GetDefaultInputModes(),
		DefaultOutputModes: wire.GetDefaultOutputModes(),
	}, nil
}

// templateBase returns the part of an ActorTemplate's name kagent derives from agent's name, before the revision.
// It lowercases, turns "_" into "-", and cuts the name to 50 characters without a trailing "-", as kagent does.
func templateBase(agent string) string {
	base := strings.ToLower(strings.ReplaceAll(agent, "_", "-"))
	if len(base) > 50 {
		base = strings.TrimRight(base[:50], "-")
	}
	return base
}

// Revision returns the revision kagent pinned the Session of the request in ctx to, or "" when the request isn't kagent's.
func Revision(ctx context.Context) string {
	callCtx, ok := a2asrv.CallContextFrom(ctx)
	if !ok {
		return ""
	}
	values, ok := callCtx.ServiceParams().Get(RevisionHeader)
	if !ok || len(values) == 0 {
		return ""
	}
	return values[0]
}
