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
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay"
	"github.com/ktock/checkpointd/cmd/checkpointd/session"
	config "github.com/ktock/checkpointd/internal/config/checkpointd"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/proto"
)

func TestBuildAgentCard_ComputesInfraFieldsNotFromConfig(t *testing.T) {
	content := &config.AgentCardConfig{Name: "Workflow", Description: "desc"}
	card := buildAgentCard(content, "workflow", "http://checkpointd.example.svc:80/agents/workflow/")

	if card.Capabilities.Streaming || card.Capabilities.PushNotifications {
		t.Errorf("Capabilities = %+v, want both false regardless of content", card.Capabilities)
	}
	if len(card.SupportedInterfaces) != 2 {
		t.Fatalf("len(SupportedInterfaces) = %d, want 2 (checkpointd-internal + real JSON-RPC)", len(card.SupportedInterfaces))
	}
	if got, want := card.SupportedInterfaces[0].URL, hop.CheckpointdURLPrefix+"workflow"; got != want {
		t.Errorf("SupportedInterfaces[0].URL = %q, want %q (the checkpointd-internal one, ahead of the real one)", got, want)
	}
	if got, want := card.SupportedInterfaces[1].URL, "http://checkpointd.example.svc:80/agents/workflow/"; got != want {
		t.Errorf("SupportedInterfaces[1].URL = %q, want %q", got, want)
	}
	if card.Name != "Workflow" || card.Description != "desc" {
		t.Errorf("content fields not carried through: Name=%q Description=%q", card.Name, card.Description)
	}
}

// TestBuildAgentCard_TopLevelSlicesNeverNil (CARD-STRUCT-001) confirms
// DefaultInputModes, DefaultOutputModes, and Skills never marshal as JSON
// null, which the AgentCard schema rejects: none has `omitempty`, so unset
// config would otherwise leave them nil.
func TestBuildAgentCard_TopLevelSlicesNeverNil(t *testing.T) {
	content := &config.AgentCardConfig{Name: "Workflow", Description: "desc"} // modes/skills deliberately unset
	card := buildAgentCard(content, "workflow", "http://checkpointd.example.svc:80/agents/workflow/")

	if card.DefaultInputModes == nil {
		t.Error("DefaultInputModes is nil, want a non-nil (possibly empty) slice")
	}
	if card.DefaultOutputModes == nil {
		t.Error("DefaultOutputModes is nil, want a non-nil (possibly empty) slice")
	}
	if card.Skills == nil {
		t.Error("Skills is nil, want a non-nil (possibly empty) slice")
	}

	b, err := json.Marshal(card)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	for _, field := range []string{"defaultInputModes", "defaultOutputModes", "skills"} {
		if strings.Contains(string(b), `"`+field+`":null`) {
			t.Errorf("marshaled card contains %q, want an empty array instead: %s", `"`+field+`":null`, b)
		}
	}
}

// TestBuildAgentCard_SkillTagsNeverNil (CARD-STRUCT-001) confirms Tags
// never marshals as JSON null, which the AgentCard schema rejects: Tags has
// no `omitempty`, so an unset nil slice would otherwise do exactly that.
func TestBuildAgentCard_SkillTagsNeverNil(t *testing.T) {
	content := &config.AgentCardConfig{
		Name:   "Workflow",
		Skills: []config.AgentCardSkillConfig{{ID: "s1", Name: "Skill 1"}}, // Tags deliberately unset
	}
	card := buildAgentCard(content, "workflow", "http://checkpointd.example.svc:80/agents/workflow/")

	if len(card.Skills) != 1 {
		t.Fatalf("len(Skills) = %d, want 1", len(card.Skills))
	}
	if card.Skills[0].Tags == nil {
		t.Error("Skills[0].Tags is nil, want a non-nil (possibly empty) slice")
	}

	b, err := json.Marshal(card)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(b), `"tags":null`) {
		t.Errorf("marshaled card contains \"tags\":null, want an empty array instead: %s", b)
	}
}

// TestWaitForBaseURL_WaitsUntilReady confirms startup waits through unready answers and returns once /ready answers 200.
func TestWaitForBaseURL_WaitsUntilReady(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ready" {
			t.Errorf("probed %q, want /ready", r.URL.Path)
		}
		if calls.Add(1) <= 3 {
			http.Error(w, "not yet", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	if !waitForBaseURL(context.Background(), srv.URL+"/", 5*time.Second, 5*time.Millisecond) {
		t.Fatal("waitForBaseURL = false, want true once the server answers 200")
	}
	if got := calls.Load(); got != 4 {
		t.Errorf("probed %d times, want 4 (three 503s, then 200)", got)
	}
}

// TestWaitForBaseURL_GivesUpAfterTimeout confirms an address that never answers 200 makes startup proceed after the timeout.
func TestWaitForBaseURL_GivesUpAfterTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "never ready", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	start := time.Now()
	if waitForBaseURL(context.Background(), srv.URL, 150*time.Millisecond, 10*time.Millisecond) {
		t.Fatal("waitForBaseURL = true for a server that never answers 200")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("waited %s, want it to stop near the 150ms timeout", elapsed)
	}
}

// TestWaitForBaseURL_StopsWhenContextEnds confirms shutdown during startup is not held up by the wait.
func TestWaitForBaseURL_StopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	if waitForBaseURL(ctx, "http://127.0.0.1:1", time.Minute, 10*time.Millisecond) {
		t.Fatal("waitForBaseURL = true for an unreachable address")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("waited %s after the context ended, want it to return promptly", elapsed)
	}
}

// newTestSessions returns the sessions and task recorder of a test server whose agents are harnesses, on a fresh SQLite event log.
func newTestSessions(t *testing.T, harnesses map[string]harness.Harness) (*session.SessionsManager, *sqlTaskRecorder, eventlog.EventLog) {
	t.Helper()
	el, err := eventlog.OpenSQLiteEventLog(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteEventLog: %v", err)
	}
	reg := controller.NewRegistry()
	for id, h := range harnesses {
		if err := reg.RegisterHarness(id, h); err != nil {
			t.Fatalf("RegisterHarness(%q): %v", id, err)
		}
	}
	c, err := controller.New(context.Background(), controller.Config{Registry: reg, EventLogBuilder: func() (eventlog.EventLog, error) { return el, nil }})
	if err != nil {
		t.Fatalf("controller.New: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	db, dialect, _ := eventlog.SQLDB(el)
	ss, err := session.New(context.Background(), relay.Relayer{Controller: c, Log: el}, db, dialect, "pod-1", "uid-1")
	if err != nil {
		t.Fatalf("session.New: %v", err)
	}
	ss.MarkResumed()
	recorder, err := newSQLTaskRecorder(db, dialect)
	if err != nil {
		t.Fatalf("newSQLTaskRecorder: %v", err)
	}
	t.Cleanup(func() {
		// Sessions still held stop retrying, so they leave before the database closes.
		ss.StartDrain()
		deadline := time.Now().Add(5 * time.Second)
		for ss.Active() > 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	})
	return ss, recorder, el
}

// fakeHarness implements harness.Harness by calling respond on whatever was
// queued for the turn, parsed as an A2A message (nil if it doesn't parse).
// Each Start call gets a fresh fakeExecution, so any state that must survive
// across turns/attempts belongs on respond, not the execution. Every
// conversationID Start is called with is recorded, in order, so tests can
// assert on exactly which actor id a run used.
type fakeHarness struct {
	respond func(in *hop.Envelope) (*hop.Envelope, error)
	// respondCtx, when set, replaces respond and also gets the turn's context.
	respondCtx func(ctx context.Context, in *hop.Envelope) (*hop.Envelope, error)

	mu     sync.Mutex
	starts []string
}

func (h *fakeHarness) Start(ctx context.Context, conversationID string, config []byte, resume harness.ResumePoint) (harness.Execution, error) {
	h.mu.Lock()
	h.starts = append(h.starts, conversationID)
	h.mu.Unlock()
	return &fakeExecution{harness: h, id: "exec-" + conversationID}, nil
}

type fakeExecution struct {
	harness *fakeHarness
	id      string
	pending []*proto.Step
}

func (e *fakeExecution) ID() string { return e.id }

func (e *fakeExecution) Queue(ctx context.Context, steps ...*proto.Step) error {
	e.pending = append(e.pending, steps...)
	return nil
}

func (e *fakeExecution) Run(ctx context.Context, handler harness.Handler) error {
	in, _ := hop.Parse(latestText(e.pending))
	respond := e.harness.respond
	if e.harness.respondCtx != nil {
		respond = func(in *hop.Envelope) (*hop.Envelope, error) { return e.harness.respondCtx(ctx, in) }
	}
	out, err := respond(in)
	if err != nil {
		return err
	}
	// Mirrors harness/runtime.go's Connect, which centrally stamps every
	// real reply with the delivered turn's own StepID (see its own doc
	// comment) -- individual respond closures below build out from scratch
	// and never set this themselves, matching how a real
	// a2asrv.AgentExecutor never touches StepID either.
	if in != nil && out != nil {
		out.StepID = in.StepID
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if err := handler.OnMessage(ctx, e.id, textStep(string(b))); err != nil {
		return err
	}
	return handler.OnComplete(ctx, e.id)
}

func (e *fakeExecution) Checkpoint(ctx context.Context) (harness.Checkpoint, error) { return harness.Checkpoint{}, nil }

func (e *fakeExecution) Close(ctx context.Context) error { return nil }

// latestText returns the text of the *last* Content_Text step, not the
// first: execA2A appends a turn's new input after any forwarded history
// (see historySteps), so the first match would return stale history instead
// of the turn's actual new input on any turn after the first.
func latestText(steps []*proto.Step) string {
	var text string
	for _, s := range steps {
		c := s.GetContent()
		if c == nil {
			continue
		}
		for _, ct := range c.Content {
			if t := ct.GetText(); t != nil {
				text = t.Text
			}
		}
	}
	return text
}

// envNew returns a fresh Envelope carrying a plain-text Message as its Data.
// Its TaskID is deliberately left unset, marking it a new, independent task
// rather than a continuation -- use envReply to continue an existing one.
func envNew(role a2a.MessageRole, from, to, data string) *hop.Envelope {
	return &hop.Envelope{From: from, To: to, Data: hop.Data{Message: a2a.NewMessage(role, a2a.NewTextPart(data)), Type: hop.DataTypeMessage}}
}

// envReply returns a fresh Envelope replying to in, carrying in's TaskID
// forward so a chain of replies stays part of the same task. in == nil is
// treated the same as envNew (nothing to carry forward).
func envReply(in *hop.Envelope, role a2a.MessageRole, to, data string) *hop.Envelope {
	env := envNew(role, "", to, data)
	env.Reply = true
	if in == nil {
		return env
	}
	// Task-shaped in has no Message, so its real TaskID lives on the Task.
	switch {
	case in.Data.Task != nil:
		env.Data.Message.TaskID = in.Data.Task.ID
	case in.Data.Message != nil:
		env.Data.Message.TaskID = in.Data.Message.TaskID
	}
	return env
}

// inMessage returns in's turn content: the bare Message a hop carries, or
// its Task's Status.Message when in is Task-shaped instead. Message and
// Task are mutually exclusive, so this is a plain either/or read, never a
// merge of two fields that could disagree.
func inMessage(in *hop.Envelope) *a2a.Message {
	if in == nil {
		return nil
	}
	if in.Data.Task != nil {
		return in.Data.Task.Status.Message
	}
	return in.Data.Message
}

// textOf returns msg's first Part's text, or "" if msg has none.
func textOf(msg *a2a.Message) string {
	if msg == nil || len(msg.Parts) == 0 {
		return ""
	}
	return msg.Parts[0].Text()
}

// replyFrom is envReply plus the "from" stamp a real harness adds, which
// fakeHarness must supply itself since it implements harness.Harness
// directly, below the SDK layer that normally sets it.
func replyFrom(in *hop.Envelope, from, to, data string) *hop.Envelope {
	reply := envReply(in, a2a.MessageRoleAgent, to, data)
	reply.From = from
	return reply
}

// taskReply is replyFrom's Task-shaped counterpart, for an executor that
// yields a Task directly instead of a bare Message: state as
// Task.Status.State, data as Task.Status.Message's text. Task.ID is the one
// checkpointd assigned on in, else the TaskID replyFrom already propagated,
// minting a fresh one only for a genuinely new task's first reply.
func taskReply(in *hop.Envelope, from, to string, state a2a.TaskState, data string) *hop.Envelope {
	reply := replyFrom(in, from, to, data)
	var id a2a.TaskID
	if in != nil {
		id = in.TaskID
	}
	if id == "" {
		id = reply.Data.Message.TaskID
	}
	if id == "" {
		id = a2a.NewTaskID()
	}
	reply.Data.Task = &a2a.Task{ID: id, Status: a2a.TaskStatus{State: state, Message: reply.Data.Message}}
	reply.Data.Message = nil
	reply.Data.Type = hop.DataTypeTask
	return reply
}

func textStep(text string) *proto.Step {
	return &proto.Step{
		Type: &proto.Step_Content{
			Content: &proto.ContentStep{
				Role: "assistant",
				Content: []*proto.Content{{
					Type: &proto.Content_Text{Text: &proto.TextContent{Text: text}},
				}},
			},
		},
	}
}
