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

package kagent

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/ktock/checkpointd/internal/harness/substrate"
	runtimev1 "github.com/ktock/checkpointd/internal/kagent/runtimev1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	protolib "google.golang.org/protobuf/proto"
)

// fakeKagentAgents serves a fixed kagent Agent set.
type fakeKagentAgents struct {
	agents []agent
}

func (f *fakeKagentAgents) listAgents(context.Context, string) ([]agent, error) {
	return f.agents, nil
}

const (
	chatRevision     = "aaaaaaaaaaaa0000000000000000000000000000000000000000000000000000"
	oldChatRevision  = "bbbbbbbbbbbb0000000000000000000000000000000000000000000000000000"
	reviewerRevision = "cccccccccccc0000000000000000000000000000000000000000000000000000"
	dataRevision     = "dddddddddddd0000000000000000000000000000000000000000000000000000"
	coldRevision     = "eeeeeeeeeeee0000000000000000000000000000000000000000000000000000"
)

// fakeDelegation answers GetDelegatedRevision for the revisions kagent delegates to checkpointd, and refuses every other one.
type fakeDelegation struct {
	delegated map[string]*runtimev1.DelegationServiceGetDelegatedRevisionResponse
	err       error
	asked     []string
}

func (f *fakeDelegation) GetDelegatedRevision(_ context.Context, in *runtimev1.DelegationServiceGetDelegatedRevisionRequest, _ ...grpc.CallOption) (*runtimev1.DelegationServiceGetDelegatedRevisionResponse, error) {
	f.asked = append(f.asked, in.GetRevision())
	if f.err != nil {
		return nil, f.err
	}
	resp, ok := f.delegated[in.GetRevision()]
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "caller is not the delegated runtime of this revision")
	}
	return resp, nil
}

// delegatedResponse is kagent's answer for a revision of agent whose actors may reach host.
func delegatedResponse(t *testing.T, atespace, agent, revision, host string) *runtimev1.DelegationServiceGetDelegatedRevisionResponse {
	t.Helper()
	policy, err := protolib.Marshal(&ateapipb.EgressPolicy{Rules: []*ateapipb.EgressRule{{Http: &ateapipb.HttpRule{Hostnames: []string{host}}}}})
	if err != nil {
		t.Fatal(err)
	}
	card, err := protolib.Marshal(&a2apb.AgentCard{Name: strings.ReplaceAll(agent, "-", "_"), Description: "Chats", Version: "v1",
		SupportedInterfaces: []*a2apb.AgentInterface{{Url: "http://127.0.0.1:80", ProtocolBinding: "GRPC", ProtocolVersion: "1.0"}}})
	if err != nil {
		t.Fatal(err)
	}
	return &runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		EgressPolicy: policy, AgentCard: card, ActorTemplateAtespace: atespace, ActorTemplateName: agent + "-" + revision[:12],
	}
}

// kagentTemplate is the ActorTemplate kagent creates for agent's revision, with a golden snapshot when golden is set.
func kagentTemplate(atespace, agent, revision string, fidelity ateapipb.SnapshotFidelity, golden bool) *ateapipb.ActorTemplate {
	tmpl := scopedTemplate(atespace, agent+"-"+revision[:12], map[string]string{
		bootstrapEnv: `{"format_version":1,"control_plane_url":"http://kagent-controller.kagent:8083","revision":"` + revision + `","sha256":"00"}`,
	}, fidelity)
	if golden {
		tmpl.Status = &ateapipb.ActorTemplateStatus{GoldenSnapshotStatus: &ateapipb.GoldenSnapshotStatus{GoldenTag: &ateapipb.ObjectRef{Atespace: atespace, Name: "golden"}}}
	}
	return tmpl
}

// TestDelegatedAgents_FollowsLatestRevision confirms each delegated kagent Agent is served from its latest revision's ActorTemplate under its namespace/name ID, and from each of its revisions under namespace/name@revision.
func TestDelegatedAgents_FollowsLatestRevision(t *testing.T) {
	memory := ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	templates := &fakeLister{templates: []*ateapipb.ActorTemplate{
		kagentTemplate("demo", "chat-agent", oldChatRevision, memory, true),
		kagentTemplate("demo", "chat-agent", chatRevision, memory, true),
		// kagent runs this revision itself, so it refuses to describe it.
		kagentTemplate("demo", "reviewer-agent", reviewerRevision, memory, true),
		// Its Harness delegates it without memory snapshots, so checkpointd ignores it.
		kagentTemplate("demo", "data-agent", dataRevision, ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, true),
		// Its golden snapshot isn't built yet, so an actor of it would have no configuration.
		kagentTemplate("demo", "cold-agent", coldRevision, memory, false),
	}}
	delegation := &fakeDelegation{delegated: map[string]*runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		chatRevision:    delegatedResponse(t, "demo", "chat-agent", chatRevision, "llama.demo.svc"),
		oldChatRevision: delegatedResponse(t, "demo", "chat-agent", oldChatRevision, "old.demo.svc"),
		dataRevision:    delegatedResponse(t, "demo", "data-agent", dataRevision, "data.demo.svc"),
		coldRevision:    delegatedResponse(t, "demo", "cold-agent", coldRevision, "cold.demo.svc"),
	}}
	agents := &fakeKagentAgents{agents: []agent{
		{namespace: "demo", name: "chat-agent", revision: chatRevision},
		{namespace: "demo", name: "data-agent", revision: dataRevision},
		{namespace: "demo", name: "reviewer-agent", revision: reviewerRevision},
		{namespace: "demo", name: "cold-agent", revision: coldRevision},
		// Not prepared yet, so it has no ActorTemplate to serve.
		{namespace: "demo", name: "new-agent"},
	}}
	d := &Discovery{agents: agents, templates: templates, delegation: delegation, namespace: "demo"}

	found, names, err := d.delegatedAgents(context.Background())
	if err != nil {
		t.Fatalf("delegatedAgents: %v", err)
	}
	if !slices.Equal(names, []string{"demo/chat-agent", "demo/data-agent", "demo/reviewer-agent", "demo/cold-agent", "demo/new-agent"}) {
		t.Errorf("names = %v, want every Agent looked at", names)
	}
	var ids []string
	for _, a := range found {
		ids = append(ids, a.id)
	}
	// Every revision whose ActorTemplate kagent keeps gets a harness, since a Session runs the revision kagent pinned it to.
	if want := []string{"demo/chat-agent", HarnessID("demo/chat-agent", oldChatRevision), HarnessID("demo/chat-agent", chatRevision)}; !slices.Equal(ids, want) {
		t.Fatalf("found %v, want %v", ids, want)
	}
	if got := found[1].template.GetMetadata().GetName(); got != "chat-agent-"+oldChatRevision[:12] {
		t.Errorf("template of %s = %s, want its own revision's", found[1].id, got)
	}
	if got := found[1].egressPolicy.GetRules()[0].GetHttp().GetHostnames(); !slices.Equal(got, []string{"old.demo.svc"}) {
		t.Errorf("egress hosts of %s = %v, want its own revision's", found[1].id, got)
	}
	for _, a := range found {
		if a.agent != "demo/chat-agent" {
			t.Errorf("harness %s tells the runtime it is %q, want the Agent's own ID", a.id, a.agent)
		}
	}
	if got := found[0].template.GetMetadata().GetName(); got != "chat-agent-"+chatRevision[:12] {
		t.Errorf("template = %s, want the latest revision's", got)
	}
	if got := found[0].egressPolicy.GetRules()[0].GetHttp().GetHostnames(); !slices.Equal(got, []string{"llama.demo.svc"}) {
		t.Errorf("egress hosts = %v, want kagent's", got)
	}
	if found[0].card.Name != "chat_agent" || found[0].card.Description != "Chats" {
		t.Errorf("card = %+v, want kagent's compiled card", found[0].card)
	}
	if !slices.Equal(templates.asked, []string{"demo"}) {
		t.Errorf("ActorTemplates listed for %v, want the Agents' one namespace once", templates.asked)
	}
	if slices.Contains(delegation.asked, coldRevision) || slices.Contains(delegation.asked, dataRevision) {
		t.Errorf("kagent was asked about %v, want no template without a golden memory snapshot asked about", delegation.asked)
	}
}

// TestDelegatedAgents_FailsWhenKagentCannotAnswer confirms a pass fails, keeping the previous agent set, when kagent can't say whether it delegates a revision or names another ActorTemplate.
func TestDelegatedAgents_FailsWhenKagentCannotAnswer(t *testing.T) {
	memory := ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	agents := &fakeKagentAgents{agents: []agent{{namespace: "demo", name: "chat-agent", revision: chatRevision}}}
	templates := &fakeLister{templates: []*ateapipb.ActorTemplate{kagentTemplate("demo", "chat-agent", chatRevision, memory, true)}}

	unavailable := &fakeDelegation{err: status.Error(codes.Unavailable, "kagent restarting")}
	if _, _, err := (&Discovery{agents: agents, templates: templates, delegation: unavailable}).delegatedAgents(context.Background()); err == nil {
		t.Error("delegatedAgents with kagent unavailable = nil, want an error")
	}
	mismatched := &fakeDelegation{delegated: map[string]*runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		chatRevision: delegatedResponse(t, "demo", "other-agent", chatRevision, "llama.demo.svc"),
	}}
	if _, _, err := (&Discovery{agents: agents, templates: templates, delegation: mismatched}).delegatedAgents(context.Background()); err == nil {
		t.Error("delegatedAgents with kagent naming another ActorTemplate = nil, want an error")
	}
}

// TestDiscovery_BuildsHarness confirms a delegated kagent Agent gets a harness with kagent's egress policy under its namespace/name ID.
func TestDiscovery_BuildsHarness(t *testing.T) {
	agents := &fakeKagentAgents{agents: []agent{{namespace: "demo", name: "chat-agent", revision: chatRevision}}}
	lister := &fakeLister{templates: []*ateapipb.ActorTemplate{kagentTemplate("demo", "chat-agent", chatRevision, ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, true)}}
	delegation := &fakeDelegation{delegated: map[string]*runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		chatRevision: delegatedResponse(t, "demo", "chat-agent", chatRevision, "llama.demo.svc"),
	}}
	d := &Discovery{agents: agents, templates: lister, delegation: delegation, namespace: "demo", releases: newTestReleases(t)}

	harnesses, cards, _, err := d.Discover(context.Background())
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	h, ok := harnesses["demo/chat-agent"].(*substrate.SubstrateHarness)
	if !ok {
		t.Fatalf("harnesses = %v, want demo/chat-agent", harnesses)
	}
	if rules := h.EgressPolicy().GetRules(); len(rules) != 1 || rules[0].GetHttp().GetHostnames()[0] != "llama.demo.svc" {
		t.Errorf("egress policy rules = %v, want kagent's rule", rules)
	}
	if cards["demo/chat-agent"].Name != "chat_agent" {
		t.Errorf("card = %+v, want kagent's compiled card", cards["demo/chat-agent"])
	}
}

// scopedTemplate is envTemplate with the snapshot fidelity kagent compiled into it.
func scopedTemplate(atespace, name string, env map[string]string, fidelity ateapipb.SnapshotFidelity) *ateapipb.ActorTemplate {
	tmpl := envTemplate(atespace, name, env)
	tmpl.SnapshotConfig = &ateapipb.SnapshotConfig{PreferredFidelity: fidelity}
	return tmpl
}

// TestMemoryFidelity confirms only fidelities that keep process memory are accepted.
func TestMemoryFidelity(t *testing.T) {
	for fidelity, want := range map[ateapipb.SnapshotFidelity]bool{
		ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY:      true,
		ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED: true,
		ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES:     false,
		ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:      false,
	} {
		if got := memoryFidelity(fidelity); got != want {
			t.Errorf("memoryFidelity(%s) = %v, want %v", fidelity, got, want)
		}
	}
}

// TestRevisionTemplate confirms only the ActorTemplate of the given revision matches.
func TestRevisionTemplate(t *testing.T) {
	templates := []*ateapipb.ActorTemplate{
		envTemplate("demo", "chat-agent-"+oldChatRevision[:12], nil),
		envTemplate("demo", "chat-agent-"+chatRevision[:12], nil),
	}
	if got := revisionTemplate(templates, chatRevision); got != templates[1] {
		t.Errorf("template = %v, want the latest revision's", got)
	}
	if got := revisionTemplate(templates, reviewerRevision); got != nil {
		t.Errorf("template = %v, want none for an unknown revision", got)
	}
}

// fakeLister serves a fixed template set and records the atespace it was asked for.
type fakeLister struct {
	templates []*ateapipb.ActorTemplate
	err       error
	asked     []string
}

func (f *fakeLister) ListActorTemplates(_ context.Context, atespace string) ([]*ateapipb.ActorTemplate, error) {
	f.asked = append(f.asked, atespace)
	return f.templates, f.err
}

// envTemplate builds a single-container ActorTemplate with env as that container's env vars.
func envTemplate(atespace, name string, env map[string]string) *ateapipb.ActorTemplate {
	var vars []*ateapipb.EnvVar
	for k, v := range env {
		vars = append(vars, &ateapipb.EnvVar{Name: k, Value: v})
	}
	return &ateapipb.ActorTemplate{
		Metadata:   &ateapipb.ResourceMetadata{Atespace: atespace, Name: name},
		Containers: []*ateapipb.Container{{Name: "main", Env: vars}},
	}
}

// TestAgentTemplates_MatchesKagentNames confirms an Agent's ActorTemplates are found by kagent's naming, including a name kagent cuts to 50 characters.
func TestAgentTemplates_MatchesKagentNames(t *testing.T) {
	long := strings.Repeat("a", 49) + "-tail"
	templates := []*ateapipb.ActorTemplate{
		envTemplate("demo", "chat-agent-"+chatRevision[:12], nil),
		envTemplate("demo", "chat-agent-extra-"+chatRevision[:12], nil),
		envTemplate("demo", strings.Repeat("a", 49)+"-"+oldChatRevision[:12], nil),
	}
	if got := agentTemplates(templates, "chat-agent"); len(got) != 1 || got[0].short != chatRevision[:12] {
		t.Errorf("chat-agent's templates = %+v, want only its own", got)
	}
	if got := agentTemplates(templates, long); len(got) != 1 || got[0].short != oldChatRevision[:12] {
		t.Errorf("templates of a name kagent cuts = %+v, want the cut name's", got)
	}
}

// TestRevision_ReadsKagentHeader confirms the revision comes from kagent's header on the request, and is empty without it.
func TestRevision_ReadsKagentHeader(t *testing.T) {
	// HTTP gives the header in its canonical case.
	ctx, _ := a2asrv.NewCallContext(context.Background(), a2asrv.NewServiceParams(map[string][]string{"X-Kagent-Revision": {chatRevision}}))
	if got := Revision(ctx); got != chatRevision {
		t.Errorf("Revision = %q, want %q", got, chatRevision)
	}
	if got := Revision(context.Background()); got != "" {
		t.Errorf("Revision without kagent's header = %q, want empty", got)
	}
	if got := HarnessID("demo/chat-agent", chatRevision); got != "demo/chat-agent@"+chatRevision[:12] {
		t.Errorf("HarnessID = %q, want the short revision", got)
	}
}

// TestListAgents_ReadsWithoutResourceVersion confirms the Agents are listed without a resource version, which Kubernetes serves as a consistent read that clearing a release relies on.
func TestListAgents_ReadsWithoutResourceVersion(t *testing.T) {
	src, err := os.ReadFile("discovery.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "Namespace(namespace).List(ctx, metav1.ListOptions{})") || strings.Contains(string(src), "ResourceVersion") {
		t.Error("discovery.go must list the Agents with empty ListOptions, so Kubernetes serves the most recent list")
	}
}

// recordingApplier records the actors it gave a policy, failing for those deleted.
type recordingApplier struct {
	applied []string
	deleted map[string]bool
}

func (r *recordingApplier) ApplyEgressPolicy(_ context.Context, actor string) error {
	if r.deleted[actor] {
		return fmt.Errorf("giving actor %s its policy: %w", actor, status.Error(codes.NotFound, "no such actor"))
	}
	r.applied = append(r.applied, actor)
	return nil
}

// TestDiscovery_PushesChangedPolicies confirms a replica gives a policy to every actor recorded on its ActorTemplate on first sight and whenever it changes, and never otherwise.
func TestDiscovery_PushesChangedPolicies(t *testing.T) {
	d := &Discovery{releases: newTestReleases(t)}
	ctx := context.Background()
	tmpl := kagentTemplate("demo", "chat-agent", chatRevision, ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, true)
	ref := &ateapipb.ObjectRef{Atespace: "demo", Name: tmpl.GetMetadata().GetName()}
	for _, actor := range []string{"conv-1", "conv-2"} {
		if err := d.releases.Use(ctx, actor, ref); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.releases.Use(ctx, "conv-other", &ateapipb.ObjectRef{Atespace: "demo", Name: "other-template"}); err != nil {
		t.Fatal(err)
	}
	first := &ateapipb.EgressPolicy{Rules: []*ateapipb.EgressRule{{Http: &ateapipb.HttpRule{Hostnames: []string{"a.example.com"}}}}}
	second := &ateapipb.EgressPolicy{Rules: []*ateapipb.EgressRule{{Http: &ateapipb.HttpRule{Hostnames: []string{"b.example.com"}}}}}
	key := templateKey(tmpl)
	for _, tc := range []struct {
		name   string
		policy *ateapipb.EgressPolicy
		want   bool
	}{
		{name: "first sight", policy: first, want: true},
		{name: "unchanged", policy: first, want: false},
		{name: "changed", policy: second, want: true},
	} {
		if got := d.setPolicy(key, tc.policy); got != tc.want {
			t.Errorf("%s: setPolicy = %v, want %v", tc.name, got, tc.want)
		}
	}
	if got := d.policy(key); !protolib.Equal(got, second) {
		t.Errorf("policy = %v, want the newest", got)
	}
	applier := &recordingApplier{deleted: map[string]bool{"conv-2": true}}
	d.applyPolicy(ctx, applier, tmpl)
	if want := []string{"conv-1"}; !slices.Equal(applier.applied, want) {
		t.Errorf("policy given to %v, want only the live actors recorded on the ActorTemplate, %v", applier.applied, want)
	}
}

// TestDelegatedAgents_SkipsDeletingRevision confirms no harness starts actors on a revision kagent is deleting.
func TestDelegatedAgents_SkipsDeletingRevision(t *testing.T) {
	agents := &fakeKagentAgents{agents: []agent{{namespace: "demo", name: "chat-agent", revision: chatRevision}}}
	templates := &fakeLister{templates: []*ateapipb.ActorTemplate{kagentTemplate("demo", "chat-agent", chatRevision, ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, true)}}
	delegation := &fakeDelegation{delegated: map[string]*runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		chatRevision: {ActorTemplateAtespace: "demo", ActorTemplateName: "chat-agent-" + chatRevision[:12], Deleting: true},
	}}
	found, _, err := (&Discovery{agents: agents, templates: templates, delegation: delegation}).delegatedAgents(context.Background())
	if err != nil || len(found) != 0 {
		t.Errorf("delegatedAgents = %v, %v, want nothing served from a deleting revision", found, err)
	}
}

// TestDiscovery_Rebuilt confirms only a revision kagent holds unmarked again lifts its release.
func TestDiscovery_Rebuilt(t *testing.T) {
	delegation := &fakeDelegation{delegated: map[string]*runtimev1.DelegationServiceGetDelegatedRevisionResponse{
		"rebuilt":  {ActorTemplateAtespace: "demo", ActorTemplateName: "agent-rebuilt"},
		"deleting": {ActorTemplateAtespace: "demo", ActorTemplateName: "agent-deleting", Deleting: true},
	}}
	d := &Discovery{delegation: delegation}
	for revision, want := range map[string]bool{"rebuilt": true, "deleting": false, "deleted": false} {
		if got, err := d.rebuilt(context.Background(), revision); err != nil || got != want {
			t.Errorf("rebuilt(%s) = %v, %v, want %v", revision, got, err, want)
		}
	}
	d.delegation = &fakeDelegation{err: status.Error(codes.Unavailable, "kagent restarting")}
	if _, err := d.rebuilt(context.Background(), "rebuilt"); err == nil {
		t.Error("rebuilt with kagent unavailable = nil error, want one so the release stays")
	}
}
