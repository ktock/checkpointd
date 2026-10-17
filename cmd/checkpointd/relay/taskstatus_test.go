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

package relay

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay/relaytest"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/proto"
)

// TestDeriveStatus_Phase confirms one read of a session's log decides how far its task got.
func TestDeriveStatus_Phase(t *testing.T) {
	const taskID a2a.TaskID = "task-1"
	sent := &proto.StepEvent{Steps: []*proto.Step{InputStep(relaytest.MustJSON(t, &hop.Envelope{From: CheckpointdIdentity, To: "a", TaskID: taskID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi")), Type: hop.DataTypeMessage}}))}}
	reply := func(env *hop.Envelope) *proto.StepEvent {
		return &proto.StepEvent{Steps: []*proto.Step{relaytest.TextStep(relaytest.MustJSON(t, env))}}
	}
	message := reply(&hop.Envelope{From: "a", Reply: true, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("hello")), Type: hop.DataTypeMessage}})
	call := reply(&hop.Envelope{From: "a", To: "b", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}})
	withTask := reply(&hop.Envelope{From: "a", Reply: true, Data: hop.Data{Task: &a2a.Task{ID: taskID, Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}, Type: hop.DataTypeTask}})
	next := &proto.StepEvent{Steps: []*proto.Step{InputStep(relaytest.MustJSON(t, &hop.Envelope{From: CheckpointdIdentity, To: "a", TaskID: taskID, StepID: "step-2", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("more")), Type: hop.DataTypeMessage}}))}}
	s := Session{ID: "ctx-1", Agent: "a"}
	for _, tc := range []struct {
		name   string
		events []*proto.StepEvent
		phase  Phase
		state  a2a.TaskState
	}{
		{"nothing delivered", nil, PhaseUnsent, a2a.TaskStateSubmitted},
		{"delivered", []*proto.StepEvent{sent}, PhasePending, a2a.TaskStateSubmitted},
		{"calling another agent", []*proto.StepEvent{sent, call}, PhasePending, a2a.TaskStateSubmitted},
		{"answered with a message", []*proto.StepEvent{sent, message}, PhaseMessage, a2a.TaskStateSubmitted},
		{"replied with its task", []*proto.StepEvent{sent, withTask}, PhaseTask, a2a.TaskStateCompleted},
		{"replied with its task, then given its next input", []*proto.StepEvent{sent, withTask, next}, PhaseTask, a2a.TaskStateCompleted},
	} {
		got := deriveStatus(tc.events, taskID, s)
		if got.Phase != tc.phase || got.State() != tc.state {
			t.Errorf("%s: phase %v, state %s, want phase %v, state %s", tc.name, got.Phase, got.State(), tc.phase, tc.state)
		}
	}
}

// TestDeriveStatus_Compensation confirms the walk counts the turns delivered since a cancellation was recorded, and keeps the agent's task and client message.
func TestDeriveStatus_Compensation(t *testing.T) {
	const taskID a2a.TaskID = "task-1"
	input := func(env *hop.Envelope) *proto.StepEvent {
		return &proto.StepEvent{Steps: []*proto.Step{InputStep(relaytest.MustJSON(t, env))}}
	}
	events := []*proto.StepEvent{
		input(&hop.Envelope{From: CheckpointdIdentity, To: "a", TaskID: taskID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi")), Type: hop.DataTypeMessage}}),
		{Steps: []*proto.Step{relaytest.TextStep(relaytest.MustJSON(t, &hop.Envelope{From: "a", To: "a", Data: hop.Data{Task: &a2a.Task{ID: taskID, Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}, Type: hop.DataTypeTask}}))}},
		{Steps: []*proto.Step{recordStep(relaytest.MustJSON(t, Record{Compensating: taskID}))}},
		input(&hop.Envelope{From: "a", To: "b", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("undo")), Type: hop.DataTypeMessage}}),
		input(&hop.Envelope{From: CheckpointdIdentity, To: "a", TaskID: taskID, Cancel: true}),
	}
	got := deriveStatus(events, taskID, Session{ID: "ctx-1", Agent: "a"})
	want := Compensation{Recorded: true, Handled: true, Turns: 2}
	if got.Compensation != want || !got.AgentHasTask || relaytest.TextOf(got.Input) != "hi" || got.State() != a2a.TaskStateWorking {
		t.Errorf("status = compensation %+v, agent has task %v, input %q, state %s, want %+v, a task at the agent, input hi and working", got.Compensation, got.AgentHasTask, relaytest.TextOf(got.Input), got.State(), want)
	}
}

// TestDeriveStatus_IsTheAgentsReport confirms the derived status, artifacts and metadata are the first agent's latest report of the task, for arbitrary logs of valid turns.
// The only exceptions are checkpointd's own: its end, which keeps the agent's report only when it reports the same end, and the working state while a compensation runs.
func TestDeriveStatus_IsTheAgentsReport(t *testing.T) {
	const taskID a2a.TaskID = "task-1"
	s := Session{ID: "ctx-1", TaskID: string(taskID), Agent: "a"}
	rng := rand.New(rand.NewPCG(1, 2))
	input := func(env *hop.Envelope) *proto.StepEvent {
		return &proto.StepEvent{Steps: []*proto.Step{InputStep(relaytest.MustJSON(t, env))}}
	}
	reply := func(env *hop.Envelope) *proto.StepEvent {
		return &proto.StepEvent{Steps: []*proto.Step{relaytest.TextStep(relaytest.MustJSON(t, env))}}
	}
	record := func(r Record) *proto.StepEvent {
		return &proto.StepEvent{Steps: []*proto.Step{recordStep(relaytest.MustJSON(t, r))}}
	}
	report := func(to string, state a2a.TaskState, n int) (*hop.Envelope, *a2a.Task) {
		task := &a2a.Task{ID: taskID, ContextID: s.ID, Status: a2a.TaskStatus{State: state, Message: a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(fmt.Sprintf("report %d", n)))}, Metadata: map[string]any{"n": n}}
		for i := range rng.IntN(3) {
			task.Artifacts = append(task.Artifacts, &a2a.Artifact{ID: a2a.ArtifactID(fmt.Sprintf("artifact %d.%d", n, i)), Parts: a2a.ContentParts{a2a.NewTextPart("part")}})
		}
		return &hop.Envelope{From: "a", To: to, Reply: true, Data: hop.Data{Task: task, Type: hop.DataTypeTask}}, task
	}
	message := func(from, to, text string) *hop.Envelope {
		return &hop.Envelope{From: from, To: to, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text)), Type: hop.DataTypeMessage}}
	}
	for run := range 500 {
		first := message(CheckpointdIdentity, "a", "first")
		first.TaskID = taskID
		events := []*proto.StepEvent{input(first)}
		var latest *a2a.Task
		compensating := false
		for n := range 1 + rng.IntN(12) {
			switch rng.IntN(6) {
			case 0:
				// The agent reports its progress to itself, as a self-continuation does.
				env, task := report("a", a2a.TaskStateWorking, n)
				events, latest = append(events, reply(env)), task
			case 1:
				// The agent calls another agent, which answers it, and neither is the task's report.
				events = append(events, reply(message("a", "b", "help")), input(message("a", "b", "help")), reply(message("b", "a", "helped")), input(message("b", "a", "helped")))
			case 2:
				// The agent answers another agent's call under that call's own task, which is never this task's report.
				other := &hop.Envelope{From: "a", To: "b", Reply: true, Data: hop.Data{Task: &a2a.Task{ID: "b-call", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}, Type: hop.DataTypeTask}}
				events = append(events, reply(other))
			case 3:
				// The agent answers the task's caller, after which a follow-up may arrive.
				states := []a2a.TaskState{a2a.TaskStateInputRequired, a2a.TaskStateAuthRequired, a2a.TaskStateCompleted}
				env, task := report("", states[rng.IntN(len(states))], n)
				events, latest = append(events, reply(env)), task
			case 4:
				followUp := message(CheckpointdIdentity, "a", fmt.Sprintf("follow-up %d", n))
				followUp.TaskID = taskID
				events = append(events, input(followUp))
			case 5:
				if !compensating && rng.IntN(4) == 0 {
					events, compensating = append(events, record(Record{Compensating: taskID})), true
				}
			}
		}
		var end *Record
		if rng.IntN(3) == 0 {
			states := []a2a.TaskState{a2a.TaskStateCanceled, a2a.TaskStateFailed}
			end = &Record{TaskEnded: taskID, State: states[rng.IntN(len(states))]}
			events = append(events, record(*end))
		}
		got := deriveStatus(events, taskID, s)
		want := a2a.TaskStatus{State: a2a.TaskStateSubmitted}
		var wantArtifacts []*a2a.Artifact
		var wantMetadata map[string]any
		if latest != nil {
			want, wantArtifacts, wantMetadata = latest.Status, latest.Artifacts, latest.Metadata
		}
		switch {
		case end != nil && want.State != end.State:
			want = a2a.TaskStatus{State: end.State}
		case end == nil && compensating:
			want.State = a2a.TaskStateWorking
		}
		// The log holds JSON, so the derived report is compared with the agent's in that form.
		same := func(a, b any) bool { return relaytest.MustJSON(t, a) == relaytest.MustJSON(t, b) }
		if !same(got.Update.Status, want) || !same(got.Artifacts, wantArtifacts) || !same(got.Update.Metadata, wantMetadata) {
			t.Fatalf("run %d: status %+v with artifacts %v and metadata %v, want the agent's latest report %+v with artifacts %v and metadata %v", run, got.Update.Status, got.Artifacts, got.Update.Metadata, want, wantArtifacts, wantMetadata)
		}
		if got.AgentHasTask != (latest != nil) {
			t.Fatalf("run %d: AgentHasTask %v, want %v", run, got.AgentHasTask, latest != nil)
		}
	}
}

// lookupLog returns a log of events built from envs and records, where an envelope is an input when its From is checkpointd or it isn't a reply.
func lookupLog(t *testing.T, items ...any) []*proto.StepEvent {
	t.Helper()
	var events []*proto.StepEvent
	for _, item := range items {
		switch v := item.(type) {
		case Record:
			events = append(events, &proto.StepEvent{Steps: []*proto.Step{recordStep(relaytest.MustJSON(t, v))}})
		case *hop.Envelope:
			step := relaytest.TextStep(relaytest.MustJSON(t, v))
			if !v.Reply {
				step = InputStep(relaytest.MustJSON(t, v))
			}
			events = append(events, &proto.StepEvent{Steps: []*proto.Step{step}})
		}
	}
	return events
}

// TestTaskLog_Lookups confirms each lookup of a task's log reads its one fact.
func TestTaskLog_Lookups(t *testing.T) {
	const taskID a2a.TaskID = "task-1"
	s := Session{ID: "ctx-1", TaskID: string(taskID), Agent: "a"}
	text := func(s string) *a2a.Message { return a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(s)) }
	client := func(s string) *hop.Envelope {
		return &hop.Envelope{From: CheckpointdIdentity, To: "a", TaskID: taskID, Data: hop.Data{Message: text(s), Type: hop.DataTypeMessage}}
	}
	task := func(id a2a.TaskID, to string, state a2a.TaskState) *hop.Envelope {
		return &hop.Envelope{From: "a", To: to, Reply: true, Data: hop.Data{Task: &a2a.Task{ID: id, Status: a2a.TaskStatus{State: state}}, Type: hop.DataTypeTask}}
	}
	call := &hop.Envelope{From: "a", To: "b", Reply: true, Data: hop.Data{Message: text("help"), Type: hop.DataTypeMessage}}
	answerToCaller := &hop.Envelope{From: "a", To: CheckpointdIdentity, Reply: true, Data: hop.Data{Message: text("hello"), Type: hop.DataTypeMessage}}

	t.Run("agentTask takes the latest report to the caller or itself", func(t *testing.T) {
		l := readTaskLog(lookupLog(t, client("go"), task(taskID, "a", a2a.TaskStateWorking), task("b-call", "b", a2a.TaskStateCompleted), task(taskID, "b", a2a.TaskStateCompleted), task(taskID, CheckpointdIdentity, a2a.TaskStateInputRequired), call), taskID)
		if got := l.agentTask(s, taskID); got == nil || got.Status.State != a2a.TaskStateInputRequired {
			t.Errorf("agentTask = %+v, want the input-required report to the caller", got)
		}
	})
	t.Run("agentTask ignores reports after the end", func(t *testing.T) {
		l := readTaskLog(lookupLog(t, client("go"), task(taskID, "a", a2a.TaskStateWorking), Record{TaskEnded: taskID, State: a2a.TaskStateCanceled}, task(taskID, CheckpointdIdentity, a2a.TaskStateCompleted)), taskID)
		if got := l.agentTask(s, taskID); got == nil || got.Status.State != a2a.TaskStateWorking {
			t.Errorf("agentTask = %+v, want the working report before the end", got)
		}
	})
	t.Run("input is the newest client message", func(t *testing.T) {
		l := readTaskLog(lookupLog(t, client("go"), task(taskID, CheckpointdIdentity, a2a.TaskStateInputRequired), client("more")), taskID)
		if got := relaytest.TextOf(l.input(taskID, text("first"))); got != "more" {
			t.Errorf("input = %q, want the follow-up", got)
		}
		if got := relaytest.TextOf(readTaskLog(nil, taskID).input(taskID, text("first"))); got != "first" {
			t.Errorf("input of an empty log = %q, want the task's first message", got)
		}
	})
	t.Run("delivered and answeredWithMessage", func(t *testing.T) {
		if readTaskLog(nil, taskID).delivered(taskID) {
			t.Error("delivered on an empty log, want false")
		}
		l := readTaskLog(lookupLog(t, client("go"), answerToCaller), taskID)
		if !l.delivered(taskID) || !l.answeredWithMessage(s) {
			t.Errorf("delivered %v and answeredWithMessage %v, want both", l.delivered(taskID), l.answeredWithMessage(s))
		}
	})
	t.Run("compensation counts turns since its record", func(t *testing.T) {
		cancel := client("")
		cancel.Cancel = true
		l := readTaskLog(lookupLog(t, client("go"), call, Record{Compensating: taskID}, cancel, client("undo")), taskID)
		if got := l.compensation(); !got.Recorded || got.Turns != 2 || !got.Handled {
			t.Errorf("compensation = %+v, want it recorded with two turns, one of them the cancel turn", got)
		}
	})
}
