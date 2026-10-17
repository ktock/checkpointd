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
	"errors"
	"fmt"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/proto"
)

// TestSQLTaskStore_KeepsTaskAsA2AGo confirms the store keeps a task's history as a2a-go's server does: each input is appended, and each status update moves the previous status message into the history.
func TestSQLTaskStore_KeepsTaskAsA2AGo(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	ctx := context.Background()
	msg := func(id, text string) *a2a.Message {
		m := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
		m.ID = id
		return m
	}
	reply := func(id, text string) *a2a.Message {
		m := a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(text))
		m.ID = id
		return m
	}
	if _, err := recorder.Accept(ctx, "ctx-1", "agent-a", msg("m1", "hi"), "", "task-1"); err != nil {
		t.Fatal(err)
	}
	question := &a2a.Task{ID: "task-1", ContextID: "ctx-1", Status: a2a.TaskStatus{State: a2a.TaskStateInputRequired, Message: reply("r1", "which one?")}}
	// Publishing the same status twice changes nothing, as a repeated publish after a crash does.
	for range 2 {
		if err := publishAsTask(ctx, recorder, "ctx-1", "agent-a", msg("m1", "hi"), question); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := recorder.Accept(ctx, "ctx-1", "agent-a", msg("m2", "the first"), "task-1", "task-1"); err != nil {
		t.Fatal(err)
	}
	// An accepted follow-up runs the task again.
	if got, err := recorder.Get(ctx, "task-1", "agent-a", nil); err != nil || got.Status.State != a2a.TaskStateWorking {
		t.Fatalf("task after its follow-up was accepted = %+v, %v, want working", got, err)
	}
	done := &a2a.Task{ID: "task-1", ContextID: "ctx-1", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted, Message: reply("r2", "done")}}
	if err := publishAsTask(ctx, recorder, "ctx-1", "agent-a", msg("m2", "the first"), done); err != nil {
		t.Fatal(err)
	}

	got, err := recorder.Get(ctx, "task-1", "agent-a", nil)
	if err != nil {
		t.Fatal(err)
	}
	var history []string
	for _, m := range got.History {
		history = append(history, textOf(m))
	}
	if want := []string{"hi", "the first", "which one?"}; fmt.Sprint(history) != fmt.Sprint(want) || got.Status.State != a2a.TaskStateCompleted || textOf(got.Status.Message) != "done" || got.ContextID != "ctx-1" {
		t.Errorf("task = history %v, state %s, message %q in %q, want history %v, completed with \"done\" in ctx-1", history, got.Status.State, textOf(got.Status.Message), got.ContextID, want)
	}
	one := 1
	if got, err := recorder.Get(ctx, "task-1", "agent-a", &one); err != nil || len(got.History) != 1 || textOf(got.History[0]) != "which one?" {
		t.Errorf("Get with a history length of 1 = %+v, %v, want only the last message", got, err)
	}
}

// TestSQLTaskStore_WithdrawLeavesNoTask confirms a task whose agent answered with a message is gone, as a2a-go keeps no task for it.
func TestSQLTaskStore_WithdrawLeavesNoTask(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	ctx := context.Background()
	if _, err := recorder.Accept(ctx, "ctx-1", "agent-a", a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi")), "", "task-1"); err != nil {
		t.Fatal(err)
	}
	if err := recorder.Withdraw(ctx, "ctx-1", "agent-a", nil, "task-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.Get(ctx, "task-1", "agent-a", nil); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("Get after Withdraw = %v, want a2a.ErrTaskNotFound", err)
	}
}

func TestSQLTaskStore_Get_UnknownTaskNotFound(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	if _, err := recorder.Get(context.Background(), "nonexistent", "agent-a", nil); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("Get(nonexistent) error = %v, want a2a.ErrTaskNotFound", err)
	}
}

// TestSQLTaskRecorder_LeavesEndedTask confirms a write never changes a task whose row already ended, whatever order the writes arrive in.
func TestSQLTaskRecorder_LeavesEndedTask(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	ctx := context.Background()
	r := recorder

	for _, state := range []a2a.TaskState{a2a.TaskStateWorking, a2a.TaskStateCanceled, a2a.TaskStateCompleted} {
		if err := publishAsTask(ctx, r, "session-1", "agent-a", nil, &a2a.Task{ID: "task-1", ContextID: "ctx-1", Status: a2a.TaskStatus{State: state}}); err != nil {
			t.Fatalf("Publish(%s): %v", state, err)
		}
	}
	stored, err := recorder.Get(ctx, "task-1", "agent-a", nil)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if stored.Status.State != a2a.TaskStateCanceled {
		t.Errorf("Status.State = %q, want %q, the first state the task ended with", stored.Status.State, a2a.TaskStateCanceled)
	}
}

// TestSQLTaskStore_TaskIsScopedToAgent confirms Get returns only the row of the agent it asks for.
func TestSQLTaskStore_TaskIsScopedToAgent(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	ctx := context.Background()

	const sharedID = a2a.TaskID("task-1")
	for _, tc := range []struct {
		owner, session string
		state          a2a.TaskState
	}{
		{"agent-a", "session-1", a2a.TaskStateWorking},
		{"agent-b", "session-2", a2a.TaskStateInputRequired},
	} {
		if err := publishAsTask(ctx, recorder, tc.session, tc.owner, nil, &a2a.Task{
			ID: sharedID, ContextID: tc.session, Status: a2a.TaskStatus{State: tc.state},
		}); err != nil {
			t.Fatalf("Publish(%s/%s): %v", tc.owner, tc.session, err)
		}
		stored, err := recorder.Get(ctx, sharedID, tc.owner, nil)
		if err != nil {
			t.Fatalf("Get(%s, %s): %v", sharedID, tc.owner, err)
		}
		if stored.Status.State != tc.state || stored.ContextID != tc.session {
			t.Errorf("Get(%s, %s) = %q in %q, want %q in %q", sharedID, tc.owner, stored.Status.State, stored.ContextID, tc.state, tc.session)
		}
	}
	if _, err := recorder.Get(ctx, sharedID, "agent-c", nil); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("Get of another agent's task error = %v, want a2a.ErrTaskNotFound", err)
	}
}

// TestSQLTaskStore_ListForAgent_FiltersByAgentAndStatus confirms
// ListForAgent scopes to one agent's own tasks, and that req.Status
// filters correctly.
func TestSQLTaskStore_ListForAgent_FiltersByAgentAndStatus(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	ctx := context.Background()

	create := func(id, owner string, state a2a.TaskState) {
		t.Helper()
		if err := publishAsTask(ctx, recorder, "", owner, nil, &a2a.Task{
			ID: a2a.TaskID(id), ContextID: "ctx", Status: a2a.TaskStatus{State: state},
		}); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}
	create("a-working", "agent-a", a2a.TaskStateWorking)
	create("a-completed", "agent-a", a2a.TaskStateCompleted)
	create("b-working", "agent-b", a2a.TaskStateWorking)

	resp, err := recorder.List(ctx, "agent-a", &a2a.ListTasksRequest{})
	if err != nil {
		t.Fatalf("ListForAgent(agent-a, {}): %v", err)
	}
	if len(resp.Tasks) != 2 {
		t.Fatalf("ListForAgent(agent-a, {}) = %d tasks, want 2", len(resp.Tasks))
	}

	resp, err = recorder.List(ctx, "agent-a", &a2a.ListTasksRequest{Status: a2a.TaskStateCompleted})
	if err != nil {
		t.Fatalf("ListForAgent(agent-a, completed): %v", err)
	}
	if len(resp.Tasks) != 1 || resp.Tasks[0].ID != "a-completed" {
		t.Fatalf("ListForAgent(agent-a, completed) = %+v, want exactly [a-completed]", resp.Tasks)
	}

	resp, err = recorder.List(ctx, "agent-b", &a2a.ListTasksRequest{})
	if err != nil {
		t.Fatalf("ListForAgent(agent-b, {}): %v", err)
	}
	if len(resp.Tasks) != 1 || resp.Tasks[0].ID != "b-working" {
		t.Fatalf("ListForAgent(agent-b, {}) = %+v, want exactly [b-working]", resp.Tasks)
	}

	// No agent scoping must see everything.
	all, err := recorder.List(ctx, "", &a2a.ListTasksRequest{})
	if err != nil {
		t.Fatalf("list({}): %v", err)
	}
	if len(all.Tasks) != 3 || all.TotalSize != 3 {
		t.Fatalf("list({}) = %d tasks (TotalSize %d), want 3", len(all.Tasks), all.TotalSize)
	}
}

// TestSQLTaskStore_List_PaginationRoundTrips confirms paging through
// NextPageToken visits every task exactly once, in a stable order, and
// terminates with an empty token.
func TestSQLTaskStore_List_PaginationRoundTrips(t *testing.T) {
	_, recorder, _ := newTestSessions(t, nil)
	ctx := context.Background()

	const n = 5
	for i := range n {
		id := fmt.Sprintf("task-%d", i)
		if err := publishAsTask(ctx, recorder, "", "agent-a", nil, &a2a.Task{
			ID: a2a.TaskID(id), ContextID: "ctx", Status: a2a.TaskStatus{State: a2a.TaskStateWorking},
		}); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	seen := map[a2a.TaskID]bool{}
	pageToken := ""
	pages := 0
	for {
		resp, err := recorder.List(ctx, "agent-a", &a2a.ListTasksRequest{PageSize: 2, PageToken: pageToken})
		if err != nil {
			t.Fatalf("ListForAgent (page %d): %v", pages, err)
		}
		if resp.TotalSize != n {
			t.Errorf("page %d: TotalSize = %d, want %d", pages, resp.TotalSize, n)
		}
		for _, task := range resp.Tasks {
			if seen[task.ID] {
				t.Fatalf("task %s returned more than once across pages", task.ID)
			}
			seen[task.ID] = true
		}
		pages++
		if resp.NextPageToken == "" {
			break
		}
		pageToken = resp.NextPageToken
		if pages > n {
			t.Fatalf("pagination did not terminate after %d pages", pages)
		}
	}
	if len(seen) != n {
		t.Errorf("saw %d distinct tasks across %d pages, want %d", len(seen), pages, n)
	}
}

// userStep wraps text as the user step checkpointd logs as an actor's input.
func userStep(text string) *proto.Step {
	return &proto.Step{Type: &proto.Step_Content{Content: &proto.ContentStep{Role: "user", Content: []*proto.Content{{Type: &proto.Content_Text{Text: &proto.TextContent{Text: text}}}}}}}
}

// publishAsTask publishes task's status and artifacts to store, as the session publishes an agent's reply.
func publishAsTask(ctx context.Context, store interface {
	Publish(context.Context, string, string, *a2a.Message, *a2a.TaskStatusUpdateEvent, []*a2a.Artifact) error
}, sessionID, agent string, input *a2a.Message, task *a2a.Task) error {
	return store.Publish(ctx, sessionID, agent, input, &a2a.TaskStatusUpdateEvent{TaskID: task.ID, ContextID: task.ContextID, Status: task.Status, Metadata: task.Metadata}, task.Artifacts)
}
