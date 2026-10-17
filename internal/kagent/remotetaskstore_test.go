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
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1/pbconv"
	runtimev1 "github.com/ktock/checkpointd/internal/kagent/runtimev1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// fakeTaskStore keeps one task and records the states written to it and the versions settled.
type fakeTaskStore struct {
	runtimev1.TaskStoreServiceClient
	task    *a2a.Task
	version int64
	written []a2a.TaskState
	settled []int64
	// events records whether each UpdateTask carried the whole task as its event.
	events []bool
	// updateErr fails every UpdateTask when set.
	updateErr error
	// endOnUpdate makes the stored task end just before a failing UpdateTask, as a concurrent end does.
	endOnUpdate bool
	// createErr fails every CreateTask when set.
	createErr error
	// settleErr fails every SettleTask when set.
	settleErr error
	// moveOnSettle makes the stored version change just before a failing SettleTask, as another write does.
	moveOnSettle bool
}

func (f *fakeTaskStore) GetTask(context.Context, *runtimev1.TaskStoreServiceGetTaskRequest, ...grpc.CallOption) (*runtimev1.TaskStoreServiceGetTaskResponse, error) {
	if f.task == nil {
		return nil, status.Error(codes.NotFound, "no task")
	}
	wire, err := pbconv.ToProtoTask(f.task)
	if err != nil {
		return nil, err
	}
	return &runtimev1.TaskStoreServiceGetTaskResponse{Stored: &runtimev1.StoredTask{Task: wire, Version: f.version}}, nil
}

func (f *fakeTaskStore) write(_ any, task *a2a.Task) int64 {
	f.task = task
	f.version++
	f.written = append(f.written, task.Status.State)
	return f.version
}

func (f *fakeTaskStore) CreateTask(_ context.Context, in *runtimev1.TaskStoreServiceCreateTaskRequest, _ ...grpc.CallOption) (*runtimev1.TaskStoreServiceCreateTaskResponse, error) {
	if f.createErr != nil {
		return nil, f.createErr
	}
	task, err := pbconv.FromProtoTask(in.Task)
	if err != nil {
		return nil, err
	}
	return &runtimev1.TaskStoreServiceCreateTaskResponse{Version: f.write(in.Task, task)}, nil
}

func (f *fakeTaskStore) UpdateTask(_ context.Context, in *runtimev1.TaskStoreServiceUpdateTaskRequest, _ ...grpc.CallOption) (*runtimev1.TaskStoreServiceUpdateTaskResponse, error) {
	if f.updateErr != nil {
		if f.endOnUpdate {
			f.task = &a2a.Task{ID: f.task.ID, ContextID: f.task.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}
		}
		return nil, f.updateErr
	}
	if in.ExpectedVersion != f.version {
		return nil, status.Error(codes.Aborted, "version changed")
	}
	task, err := pbconv.FromProtoTask(in.Task)
	if err != nil {
		return nil, err
	}
	f.events = append(f.events, in.GetEvent().GetTask() != nil)
	return &runtimev1.TaskStoreServiceUpdateTaskResponse{Version: f.write(in.Task, task)}, nil
}

func (f *fakeTaskStore) SettleTask(_ context.Context, in *runtimev1.TaskStoreServiceSettleTaskRequest, _ ...grpc.CallOption) (*runtimev1.TaskStoreServiceSettleTaskResponse, error) {
	f.settled = append(f.settled, in.Version)
	if f.settleErr != nil {
		if f.moveOnSettle {
			f.version++
		}
		return nil, f.settleErr
	}
	return &runtimev1.TaskStoreServiceSettleTaskResponse{}, nil
}

// TestRemoteTaskStore_Turns confirms each turn is published the way kagent's own runtime writes it, and repeating a publish changes nothing.
func TestRemoteTaskStore_Turns(t *testing.T) {
	store := &fakeTaskStore{}
	p := &RemoteTaskStore{client: store}
	ctx := context.Background()
	reply := func(id string) *a2a.Task {
		return &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateInputRequired, Message: &a2a.Message{ID: id, Role: a2a.MessageRoleAgent}}}
	}

	if err := p.publishOnce(ctx, "ns/agent", &a2a.Message{ID: "in-1", Role: a2a.MessageRoleUser}, reply("out-1")); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.written, []a2a.TaskState{a2a.TaskStateSubmitted, a2a.TaskStateInputRequired}) || !slices.Equal(store.settled, []int64{2}) {
		t.Fatalf("first turn wrote %v and settled %v, want submitted then input-required, settled at 2", store.written, store.settled)
	}

	// A continuation of a waiting task is first recorded as working, since kagent settles only a change into waiting.
	if err := p.publishOnce(ctx, "ns/agent", &a2a.Message{ID: "in-2", Role: a2a.MessageRoleUser}, reply("out-2")); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.written[2:], []a2a.TaskState{a2a.TaskStateWorking, a2a.TaskStateInputRequired}) || store.settled[1] != 4 {
		t.Fatalf("second turn wrote %v and settled %v, want working then input-required, settled at 4", store.written[2:], store.settled)
	}
	var history []string
	for _, m := range store.task.History {
		history = append(history, m.ID)
	}
	if !slices.Equal(history, []string{"in-1", "out-1", "in-2"}) {
		t.Errorf("history = %v, want both inputs and the first reply", history)
	}

	// A resumed relay loop publishing the same turn again only settles it.
	if err := p.publishOnce(ctx, "ns/agent", &a2a.Message{ID: "in-2", Role: a2a.MessageRoleUser}, reply("out-2")); err != nil {
		t.Fatal(err)
	}
	if len(store.written) != 4 {
		t.Errorf("repeated publish wrote %v, want nothing new", store.written[4:])
	}
	if slices.Contains(store.events, true) {
		t.Errorf("UpdateTask carried the whole task = %v, want only status events for replies that change nothing else", store.events)
	}
}

// TestRemoteTaskStore_ContentChangeSendsTask confirms a reply that changes artifacts is published with the whole task as its event, since kagent cannot replay that change from a status update.
func TestRemoteTaskStore_ContentChangeSendsTask(t *testing.T) {
	store := &fakeTaskStore{}
	p := &RemoteTaskStore{client: store}
	ctx := context.Background()
	input := &a2a.Message{ID: "in-1", Role: a2a.MessageRoleUser}
	if err := p.publishOnce(ctx, "ns/agent", input, &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateSubmitted}}); err != nil {
		t.Fatal(err)
	}
	reply := &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted},
		Artifacts: []*a2a.Artifact{{ID: "a", Parts: a2a.ContentParts{a2a.NewTextPart("x")}}}}
	if err := p.publishOnce(ctx, "ns/agent", input, reply); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(store.events, []bool{true}) {
		t.Errorf("UpdateTask carried the whole task = %v, want [true] for a reply that adds an artifact", store.events)
	}
	if len(store.task.Artifacts) != 1 {
		t.Errorf("stored task has %d artifacts, want 1", len(store.task.Artifacts))
	}
}

// sessionListStore answers ListTasks for the kagent Sessions in sessions, recording the Session each call acts for.
type sessionListStore struct {
	runtimev1.TaskStoreServiceClient
	sessions map[string]bool
	actsFor  []string
}

func (f *sessionListStore) ListTasks(ctx context.Context, in *runtimev1.TaskStoreServiceListTasksRequest, _ ...grpc.CallOption) (*runtimev1.TaskStoreServiceListTasksResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	f.actsFor = append(f.actsFor, md.Get(delegatedSessionHeader)...)
	if !f.sessions[in.SessionId] {
		return nil, status.Error(codes.NotFound, "session or task does not exist")
	}
	return &runtimev1.TaskStoreServiceListTasksResponse{}, nil
}

// TestRemoteTaskStore_SessionExists confirms a kagent Session counts as deleted only when kagent's TaskStore answers NotFound.
func TestRemoteTaskStore_SessionExists(t *testing.T) {
	store := &sessionListStore{sessions: map[string]bool{"live": true}}
	p := &RemoteTaskStore{client: store}
	ctx := context.Background()
	if ok, err := p.SessionExists(ctx, "ns/agent", "live"); err != nil || !ok {
		t.Errorf("SessionExists(live) = %v, %v, want true", ok, err)
	}
	if ok, err := p.SessionExists(ctx, "ns/agent", "deleted"); err != nil || ok {
		t.Errorf("SessionExists(deleted) = %v, %v, want false", ok, err)
	}
	if want := []string{"live", "deleted"}; !slices.Equal(store.actsFor, want) {
		t.Errorf("delegated Sessions = %v, want %v", store.actsFor, want)
	}
}

// TestNextHistory confirms a new input is recorded after the previous reply, and a repeated publish adds nothing.
func TestNextHistory(t *testing.T) {
	task := &a2a.Task{ID: "t", ContextID: "c"}
	first := &a2a.Message{ID: "in-1"}
	reply := &a2a.Message{ID: "out-1"}
	stored := &a2a.Task{ID: "t", ContextID: "c", History: []*a2a.Message{first}, Status: a2a.TaskStatus{State: a2a.TaskStateInputRequired, Message: reply}}

	second := &a2a.Message{ID: "in-2"}
	history := nextHistory(stored, second, task)
	var ids []string
	for _, m := range history {
		ids = append(ids, m.ID)
	}
	if !slices.Equal(ids, []string{"in-1", "out-1", "in-2"}) {
		t.Errorf("history = %v, want the previous reply before the new input", ids)
	}
	if history[2].TaskID != "t" || history[2].ContextID != "c" {
		t.Errorf("input = %+v, want it stamped with the task's IDs", history[2])
	}
	if again := nextHistory(stored, first, task); len(again) != 1 {
		t.Errorf("history = %v, want nothing added for an input already recorded", again)
	}
}

// TestRemoteTaskStore_PublishClassifiesErrors confirms Publish makes one attempt, and marks an error rejected only when retrying can never succeed.
// kagent answers FailedPrecondition both while another send's dispatch is pending and for a task that ended, so only a stored task that ended makes it final.
func TestRemoteTaskStore_PublishClassifiesErrors(t *testing.T) {
	ctx := context.Background()
	canceled := &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateCanceled}}
	for _, tc := range []struct {
		name         string
		ended        bool
		err          error
		wantRejected bool
	}{
		{"pending dispatch", false, status.Error(codes.FailedPrecondition, "another dispatch is pending"), false},
		{"task ended meanwhile", true, status.Error(codes.FailedPrecondition, "a terminal task cannot be updated"), true},
		{"unavailable", false, status.Error(codes.Unavailable, "down"), false},
		{"permission denied", false, status.Error(codes.PermissionDenied, "denied"), false},
		{"invalid argument", false, status.Error(codes.InvalidArgument, "bad"), false},
		{"session gone", false, status.Error(codes.NotFound, "session or task does not exist"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeTaskStore{task: &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateInputRequired}}, version: 1, updateErr: tc.err, endOnUpdate: tc.ended}
			p := &RemoteTaskStore{client: store}
			err := publishAsTask(ctx, p, "s", "ns/agent", nil, canceled)
			if err == nil || errors.Is(err, ErrRejected) != tc.wantRejected {
				t.Errorf("Publish = %v, want an error that is rejected %v", err, tc.wantRejected)
			}
		})
	}
}

// TestRemoteTaskStore_SettleAborted confirms a settle kagent aborts counts as done only while the version it was asked about is still current, since kagent then has no boundary there.
func TestRemoteTaskStore_SettleAborted(t *testing.T) {
	task := &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}
	for _, moved := range []bool{false, true} {
		store := &fakeTaskStore{task: task, version: 1, settleErr: status.Error(codes.Aborted, "not a boundary"), moveOnSettle: moved}
		p := &RemoteTaskStore{client: store}
		err := publishAsTask(context.Background(), p, "s", "ns/agent", nil, task)
		if (err != nil) != moved || errors.Is(err, ErrRejected) {
			t.Errorf("Publish with the version moved %v = %v", moved, err)
		}
	}
}

// TestRemoteTaskStore_AcceptRejectsUnreservedDispatch confirms Accept gives up at once when kagent rejects the send's dispatch, which kagent reports as FailedPrecondition before it holds any task.
func TestRemoteTaskStore_AcceptRejectsUnreservedDispatch(t *testing.T) {
	store := &fakeTaskStore{createErr: status.Error(codes.FailedPrecondition, "dispatch expired or was revoked before acceptance")}
	p := &RemoteTaskStore{client: store}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	input := &a2a.Message{ID: "in", Role: a2a.MessageRoleUser, ContextID: "c"}
	if accepted, err := p.Accept(ctx, "s", "ns/agent", input, "", "t"); err != nil || accepted {
		t.Errorf("Accept = %v, %v, want it refused without retrying", accepted, err)
	}
}

// TestRetryable confirms only errors that may pass on a later attempt are retried, and a deleted Session is not.
func TestRetryable(t *testing.T) {
	for code, want := range map[codes.Code]bool{
		codes.Unavailable:        true,
		codes.Aborted:            true,
		codes.NotFound:           false,
		codes.FailedPrecondition: false,
		codes.PermissionDenied:   false,
	} {
		if got := retryable(fmt.Errorf("publishing: %w", status.Error(code, "x"))); got != want {
			t.Errorf("retryable(%s) = %v, want %v", code, got, want)
		}
	}
}

// TestRemoteTaskStore_SessionTask confirms each step of a session's task is published in the state kagent expects, including failing it.
func TestRemoteTaskStore_SessionTask(t *testing.T) {
	store := &fakeTaskStore{}
	p := &RemoteTaskStore{client: store}
	ctx := context.Background()
	input := &a2a.Message{ID: "in", Role: a2a.MessageRoleUser, ContextID: "c"}

	if accepted, err := p.Accept(ctx, "s", "ns/agent", input, "", "t"); err != nil || !accepted {
		t.Fatal(err)
	}
	if store.task.ID != "t" || !slices.Equal(store.written, []a2a.TaskState{a2a.TaskStateSubmitted}) {
		t.Fatalf("accepting a new task wrote %v to task %s, want t submitted", store.written, store.task.ID)
	}
	if accepted, err := p.Accept(ctx, "s", "ns/agent", input, "t", "t"); err != nil || !accepted {
		t.Fatal(err)
	}
	if store.written[len(store.written)-1] != a2a.TaskStateWorking {
		t.Fatalf("accepting a continuation wrote %v, want working last", store.written)
	}

	if err := p.Withdraw(ctx, "s", "ns/agent", input, "t"); err != nil {
		t.Fatal(err)
	}
	if store.written[len(store.written)-1] != a2a.TaskStateFailed {
		t.Fatalf("withdrawing wrote %v, want failed last", store.written)
	}

	// kagent never changes a task that ended, so canceling the failed task keeps it failed.
	written := len(store.written)
	canceled := &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateCanceled}}
	if err := publishAsTask(ctx, p, "s", "ns/agent", nil, canceled); err != nil {
		t.Fatal(err)
	}
	if len(store.written) != written {
		t.Fatalf("canceling the failed task wrote %v, want nothing new", store.written[written:])
	}

	store.task = &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}
	if err := publishAsTask(ctx, p, "s", "ns/agent", nil, canceled); err != nil {
		t.Fatal(err)
	}
	if store.written[len(store.written)-1] != a2a.TaskStateCanceled {
		t.Errorf("canceling wrote %v, want canceled last", store.written)
	}
}

// publishAsTask publishes task's status and artifacts to store, as the session publishes an agent's reply.
func publishAsTask(ctx context.Context, store interface {
	Publish(context.Context, string, string, *a2a.Message, *a2a.TaskStatusUpdateEvent, []*a2a.Artifact) error
}, sessionID, agent string, input *a2a.Message, task *a2a.Task) error {
	return store.Publish(ctx, sessionID, agent, input, &a2a.TaskStatusUpdateEvent{TaskID: task.ID, ContextID: task.ContextID, Status: task.Status, Metadata: task.Metadata}, task.Artifacts)
}
