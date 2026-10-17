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

// Package relaytest holds the fake agents and messages that the relay's and the session's tests share.
package relaytest

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/proto"
)

// FakeHarness implements harness.Harness by calling Respond on the turn's input, parsed as an A2A message (nil if it doesn't parse).
// Each Start call gets a fresh execution, so any state that must survive across turns belongs on Respond.
// Every conversation ID Start is called with is recorded in Starts, in order.
type FakeHarness struct {
	// Respond answers a turn's input.
	Respond func(in *hop.Envelope) (*hop.Envelope, error)
	// RespondCtx, when set, replaces Respond and also gets the turn's context.
	RespondCtx func(ctx context.Context, in *hop.Envelope) (*hop.Envelope, error)
	// Starts is every conversation ID Start was called with.
	Starts []string

	mu sync.Mutex
}

// Start records conversationID and returns a fresh execution.
func (h *FakeHarness) Start(ctx context.Context, conversationID string, config []byte, resume harness.ResumePoint) (harness.Execution, error) {
	h.mu.Lock()
	h.Starts = append(h.Starts, conversationID)
	h.mu.Unlock()
	return &fakeExecution{harness: h, id: "exec-" + conversationID}, nil
}

// StartedFor returns how many turns h started for actor.
func (h *FakeHarness) StartedFor(actor string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, id := range h.Starts {
		if id == actor {
			n++
		}
	}
	return n
}

// fakeExecution runs one turn of a FakeHarness.
type fakeExecution struct {
	harness *FakeHarness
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
	assigned := assignedTask(e.pending)
	respond := e.harness.Respond
	if e.harness.RespondCtx != nil {
		respond = func(in *hop.Envelope) (*hop.Envelope, error) { return e.harness.RespondCtx(ctx, in) }
	}
	out, err := respond(in)
	if err != nil {
		return err
	}
	// A real harness stamps every reply with the delivered turn's StepID, which Respond never sets itself.
	if in != nil && out != nil {
		out.StepID = in.StepID
	}
	// A real harness keeps the agent's task for the task's later turns, so a task-shaped reply that names no task is the actor's assigned one.
	if out != nil && out.Data.Type == hop.DataTypeTask && out.Data.Task != nil && out.Data.Task.ID == "" {
		out.Data.Task.ID = assigned
		if assigned == "" {
			out.Data.Task.ID = a2a.NewTaskID()
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if err := handler.OnMessage(ctx, e.id, TextStep(string(b))); err != nil {
		return err
	}
	return handler.OnComplete(ctx, e.id)
}

func (e *fakeExecution) Checkpoint(ctx context.Context) (harness.Checkpoint, error) { return harness.Checkpoint{}, nil }

func (e *fakeExecution) Close(ctx context.Context) error { return nil }

// FakeDeleterHarness is a FakeHarness that can also delete actors, and records every actor it deleted in Deleted.
type FakeDeleterHarness struct {
	*FakeHarness
	// Deleted is every actor ID DeleteActor was called with.
	Deleted []string

	mu sync.Mutex
}

// DeleteActor records actorID.
func (h *FakeDeleterHarness) DeleteActor(ctx context.Context, actorID string) error {
	h.mu.Lock()
	h.Deleted = append(h.Deleted, actorID)
	h.mu.Unlock()
	return nil
}

// DeletedActors returns a copy of Deleted, read under h's lock, for a test whose agents still run.
func (h *FakeDeleterHarness) DeletedActors() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.Deleted...)
}

// assignedTask returns the task checkpointd assigned the actor's current task, which the newest of its inputs from checkpointd names, or empty when none does.
func assignedTask(steps []*proto.Step) a2a.TaskID {
	var id a2a.TaskID
	for _, s := range steps {
		c := s.GetContent()
		if c == nil {
			continue
		}
		for _, ct := range c.Content {
			if env, ok := hop.Parse(ct.GetText().GetText()); ok && env.From == "" && env.TaskID != "" {
				id = env.TaskID
			}
		}
	}
	return id
}

// latestText returns the text of the last text step, which is a turn's new input after any forwarded history.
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

// TextStep wraps text as an agent's reply step.
func TextStep(text string) *proto.Step {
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

// EnvNew returns a fresh envelope carrying a plain-text message, with no task ID, so it starts a new task.
func EnvNew(role a2a.MessageRole, from, to, data string) *hop.Envelope {
	return &hop.Envelope{From: from, To: to, Data: hop.Data{Message: a2a.NewMessage(role, a2a.NewTextPart(data)), Type: hop.DataTypeMessage}}
}

// EnvReply returns a reply to in that carries in's task ID forward, or a new envelope when in is nil.
func EnvReply(in *hop.Envelope, role a2a.MessageRole, to, data string) *hop.Envelope {
	env := EnvNew(role, "", to, data)
	env.Reply = true
	if in == nil {
		return env
	}
	// A task-shaped envelope has no message, so its task ID lives on its task.
	switch {
	case in.Data.Task != nil:
		env.Data.Message.TaskID = in.Data.Task.ID
	case in.Data.Message != nil:
		env.Data.Message.TaskID = in.Data.Message.TaskID
	}
	return env
}

// InMessage returns the message in carries, or its task's status message when in is task-shaped.
func InMessage(in *hop.Envelope) *a2a.Message {
	if in == nil {
		return nil
	}
	if in.Data.Task != nil {
		return in.Data.Task.Status.Message
	}
	return in.Data.Message
}

// TextOf returns msg's first part's text, or "" if msg has none.
func TextOf(msg *a2a.Message) string {
	if msg == nil || len(msg.Parts) == 0 {
		return ""
	}
	return msg.Parts[0].Text()
}

// ReplyFrom is EnvReply stamped with from, as a real harness stamps a reply.
func ReplyFrom(in *hop.Envelope, from, to, data string) *hop.Envelope {
	reply := EnvReply(in, a2a.MessageRoleAgent, to, data)
	reply.From = from
	return reply
}

// TaskReply is ReplyFrom shaped as a task in state, whose ID is the one checkpointd assigned on in.
// It names no task when in carries none, as an agent answering another agent's reply does, and FakeHarness then fills in the actor's assigned task, as a real harness keeps an agent's task.
func TaskReply(in *hop.Envelope, from, to string, state a2a.TaskState, data string) *hop.Envelope {
	reply := ReplyFrom(in, from, to, data)
	var id a2a.TaskID
	if in != nil {
		id = in.TaskID
	}
	reply.Data.Task = &a2a.Task{ID: id, Status: a2a.TaskStatus{State: state, Message: reply.Data.Message}}
	reply.Data.Message = nil
	reply.Data.Type = hop.DataTypeTask
	return reply
}

// MustJSON returns v encoded as JSON, failing t if it can't be.
func MustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// NewController returns a controller running harnesses and its event log, backed by a temporary SQLite database that the test closes.
func NewController(t *testing.T, harnesses map[string]harness.Harness) (*controller.Controller, eventlog.EventLog) {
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
	c, err := controller.New(context.Background(), controller.Config{
		Registry:        reg,
		EventLogBuilder: func() (eventlog.EventLog, error) { return el, nil },
	})
	if err != nil {
		t.Fatalf("controller.New: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c, el
}
