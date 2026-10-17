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
	"log/slog"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1/pbconv"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	runtimev1 "github.com/ktock/checkpointd/internal/kagent/runtimev1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	protolib "google.golang.org/protobuf/proto"
)

const (
	// dispatchHeader carries the dispatch reservation kagent's gateway made for a forwarded message.
	dispatchHeader = "x-kagent-dispatch-id"

	// dispatchMetadata is the message metadata key checkpointd keeps a forwarded message's dispatch ID in, so a resumed relay loop still has it.
	dispatchMetadata = "checkpointd.dev/kagent-dispatch-id"

	// delegatedSessionHeader names the kagent Session a call of checkpointd's acts for as its delegated runtime.
	delegatedSessionHeader = "x-kagent-delegated-session"
)

// RemoteTaskStore records checkpointd's task status in kagent's TaskStore, which it writes as the runtime of the task's kagent Session.
type RemoteTaskStore struct {
	client runtimev1.TaskStoreServiceClient
	conn   *grpc.ClientConn
}

// NewRemoteTaskStore dials kagent's gRPC API at addr, authenticating with the ServiceAccount token in tokenFile.
func NewRemoteTaskStore(addr, tokenFile string) (*RemoteTaskStore, error) {
	conn, err := dialKagent(addr, tokenFile)
	if err != nil {
		return nil, fmt.Errorf("dialing kagent at %s: %w", addr, err)
	}
	return &RemoteTaskStore{client: runtimev1.NewTaskStoreServiceClient(conn), conn: conn}, nil
}

func (p *RemoteTaskStore) Close() error {
	return p.conn.Close()
}

// publishRetry bounds the backoff between attempts to publish a task.
const (
	publishInitialRetryDelay = 1 * time.Second
	publishMaxRetryDelay     = 30 * time.Second
)

// ErrRejected is wrapped by an error of Publish or Withdraw that retrying can never fix, which means only a task that ended or a Session that is gone.
var ErrRejected = errors.New("kagent rejected the task for good")

// Accept publishes session sessionID's task as started before the first agent runs, so kagent can reject input before any work starts.
// The task is submitted under assignedTaskID until the agent has replied with taskID, after which it is working.
// It retries until kagent answers, since nothing may start before it does, and reports whether kagent accepted the send.
// Any answer but a retryable error refuses the send, including FailedPrecondition for a dispatch kagent never reserved or that expired, whose reason is logged.
func (p *RemoteTaskStore) Accept(ctx context.Context, sessionID, agent string, input *a2a.Message, taskID, assignedTaskID string) (bool, error) {
	if input == nil {
		return true, nil
	}
	task := &a2a.Task{ID: a2a.TaskID(assignedTaskID), ContextID: input.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateSubmitted}}
	if taskID != "" {
		task.ID, task.Status.State = a2a.TaskID(taskID), a2a.TaskStateWorking
	}
	delay := publishInitialRetryDelay
	for {
		err := p.publishOnce(ctx, agent, input, task)
		if err == nil {
			return true, nil
		}
		if !retryable(err) {
			slog.Info("kagent refused a task", "task", task.ID, "session", sessionID, "reason", err)
			return false, nil
		}
		slog.Info("accepting a task failed, retrying", "task", task.ID, "session", sessionID, "delay", delay, "error", err)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, publishMaxRetryDelay)
	}
}

// Task returns agent's task taskID of kagent Session sessionID, which is the task's context, as kagent holds it.
func (p *RemoteTaskStore) Task(ctx context.Context, sessionID, agent string, taskID a2a.TaskID) (*a2a.Task, error) {
	_, task, err := p.get(runtimeContext(ctx, sessionID), sessionID, taskID)
	if err != nil {
		return nil, err
	}
	if task == nil {
		return nil, a2a.ErrTaskNotFound
	}
	return task, nil
}

// Withdraw publishes the task Accept published as failed, since its first agent answered with a message, which kagent holds no task for.
func (p *RemoteTaskStore) Withdraw(ctx context.Context, sessionID, agent string, input *a2a.Message, assignedTaskID string) error {
	if input == nil {
		return nil
	}
	task := &a2a.Task{ID: a2a.TaskID(assignedTaskID), ContextID: input.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateFailed}}
	return p.publish(ctx, sessionID, agent, input, task)
}

// Publish makes kagent hold update, with the agent's artifacts, as the status of agent's task of session sessionID, as agent's reply to input in one attempt.
func (p *RemoteTaskStore) Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error {
	// kagent's TaskStore holds whole tasks, so the update is written as the task kagent holds.
	return p.publish(ctx, sessionID, agent, input, &a2a.Task{ID: update.TaskID, ContextID: update.ContextID, Status: update.Status, Artifacts: artifacts, Metadata: update.Metadata})
}

// publish makes kagent hold task of session sessionID as agent's reply to input in one attempt.
// An error that retrying can never fix wraps ErrRejected, and every other error is retried, since a status given up on is lost for good.
func (p *RemoteTaskStore) publish(ctx context.Context, sessionID, agent string, input *a2a.Message, task *a2a.Task) error {
	err := p.publishOnce(ctx, agent, input, task)
	if err == nil {
		return nil
	}
	if p.rejected(ctx, agent, task, err) {
		return fmt.Errorf("publishing task %s of session %s: %w: %w", task.ID, sessionID, ErrRejected, err)
	}
	return fmt.Errorf("publishing task %s of session %s: %w", task.ID, sessionID, err)
}

// rejected reports whether err, which publishing task failed with, means that retrying can never succeed.
// That takes a Session kagent deleted, whose context GC ends the session, or a task that ended.
// kagent answers FailedPrecondition both for a task that ended and while another send's dispatch is pending, which passes, so the stored task tells them apart.
func (p *RemoteTaskStore) rejected(ctx context.Context, agent string, task *a2a.Task, err error) bool {
	code := status.Code(errors.Unwrap(err))
	if code == codes.NotFound {
		return true
	}
	if code != codes.FailedPrecondition {
		return false
	}
	_, stored, getErr := p.get(runtimeContext(ctx, task.ContextID), task.ContextID, task.ID)
	return getErr == nil && stored != nil && stored.Status.State.Terminal()
}

// publishOnce creates the task in its kagent Session on first sight, updates it to task's status, and settles it once it waits for its caller or ends.
// It is safe to repeat, since a resumed relay loop may publish a turn again.
func (p *RemoteTaskStore) publishOnce(ctx context.Context, agent string, input *a2a.Message, task *a2a.Task) error {
	// kagent's Session ID is the task's context ID.
	sessionID := task.ContextID
	ctx = runtimeContext(ctx, sessionID)
	dispatchID := dispatchIDOf(input)

	version, stored, err := p.get(ctx, sessionID, task.ID)
	if err != nil {
		return err
	}
	if stored == nil {
		created := &a2a.Task{ID: task.ID, ContextID: task.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateSubmitted}}
		if input != nil {
			created.History = []*a2a.Message{withTaskIDs(input, task)}
		}
		wire, err := pbconv.ToProtoTask(created)
		if err != nil {
			return fmt.Errorf("encoding task %s: %w", task.ID, err)
		}
		response, err := p.client.CreateTask(ctx, &runtimev1.TaskStoreServiceCreateTaskRequest{SessionId: sessionID, Task: wire, DispatchId: dispatchID})
		if err != nil {
			return fmt.Errorf("creating task %s in kagent Session %s: %w", task.ID, sessionID, err)
		}
		version, stored = response.Version, created
	}

	state := task.Status.State
	if !sameStatus(stored.Status, task.Status) && stored.Status.State.Terminal() {
		// kagent never changes a task that ended, so the status it ended with stays.
		slog.Info("kagent's task already ended, leaving it as stored", "task", task.ID, "stored", stored.Status.State, "published", task.Status.State)
		state = stored.Status.State
	} else if !sameStatus(stored.Status, task.Status) {
		history := nextHistory(stored, input, task)
		// kagent settles only a change into a waiting or final state, so a new input to a waiting task is first recorded as working, as kagent's own runtime does.
		if stored.Status.State == task.Status.State {
			working := *task
			working.History = history
			working.Status = a2a.TaskStatus{State: a2a.TaskStateWorking}
			if version, err = p.update(ctx, sessionID, stored, &working, version, dispatchID); err != nil {
				return err
			}
			stored = &working
		}
		next := *task
		next.History = history
		if version, err = p.update(ctx, sessionID, stored, &next, version, dispatchID); err != nil {
			return err
		}
	}

	if !quiescent(state) {
		return nil
	}
	_, err = p.client.SettleTask(ctx, &runtimev1.TaskStoreServiceSettleTaskRequest{SessionId: sessionID, TaskId: string(task.ID), Version: version})
	if status.Code(err) == codes.Aborted {
		// kagent only settles a boundary write, so a version that did not move has nothing for retrying to settle.
		current, _, getErr := p.get(ctx, sessionID, task.ID)
		if getErr != nil {
			return getErr
		}
		if current == version {
			slog.Info("kagent has no boundary to settle for the task at this version, leaving it as stored", "task", task.ID, "version", version)
			return nil
		}
	}
	if err != nil {
		return fmt.Errorf("settling task %s in kagent Session %s: %w", task.ID, sessionID, err)
	}
	return nil
}

// SessionExists reports whether kagent still has agent's Session sessionID, which kagent deletes along with its A2A context.
func (p *RemoteTaskStore) SessionExists(ctx context.Context, agent, sessionID string) (bool, error) {
	// The TaskStore answers NotFound for any call to a Session that no longer exists.
	// Ending a context relies on that answer seeing every Session kagent created before, which holds since kagent reads its Postgres primary (GetSessionForRuntime) and creates a Session before it forwards a message for it.
	_, err := p.client.ListTasks(runtimeContext(ctx, sessionID), &runtimev1.TaskStoreServiceListTasksRequest{SessionId: sessionID, Request: &a2apb.ListTasksRequest{PageSize: protolib.Int32(1)}})
	if status.Code(err) == codes.NotFound {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking kagent Session %s: %w", sessionID, err)
	}
	return true, nil
}

// retryable reports whether Accept should ask again after err, since any other answer rejects the send and its caller sees that.
func retryable(err error) bool {
	switch status.Code(errors.Unwrap(err)) {
	case codes.InvalidArgument, codes.PermissionDenied, codes.Unauthenticated, codes.FailedPrecondition, codes.AlreadyExists, codes.NotFound:
		return false
	}
	return true
}

// runtimeContext makes calls to kagent's TaskStore act for Session sessionID, whose revision names checkpointd's ServiceAccount.
func runtimeContext(ctx context.Context, sessionID string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, delegatedSessionHeader, sessionID)
}

// update writes task over stored and returns the new version.
func (p *RemoteTaskStore) update(ctx context.Context, sessionID string, stored, task *a2a.Task, version int64, dispatchID *string) (int64, error) {
	wire, err := pbconv.ToProtoTask(task)
	if err != nil {
		return 0, fmt.Errorf("encoding task %s: %w", task.ID, err)
	}
	// kagent replays the event onto its stored task and rejects a result unlike task, so a change beyond the status needs the whole task as the event.
	var change a2a.Event = &a2a.TaskStatusUpdateEvent{TaskID: task.ID, ContextID: task.ContextID, Status: task.Status}
	if !sameContent(stored, task) {
		change = task
	}
	event, err := pbconv.ToProtoStreamResponse(change)
	if err != nil {
		return 0, fmt.Errorf("encoding task %s status: %w", task.ID, err)
	}
	response, err := p.client.UpdateTask(ctx, &runtimev1.TaskStoreServiceUpdateTaskRequest{SessionId: sessionID, Task: wire, ExpectedVersion: version, Event: event, DispatchId: dispatchID})
	if err != nil {
		return 0, fmt.Errorf("updating task %s in kagent Session %s: %w", task.ID, sessionID, err)
	}
	return response.Version, nil
}

// get returns the task's stored copy and version, or a nil task if kagent has none yet.
func (p *RemoteTaskStore) get(ctx context.Context, sessionID string, taskID a2a.TaskID) (int64, *a2a.Task, error) {
	response, err := p.client.GetTask(ctx, &runtimev1.TaskStoreServiceGetTaskRequest{SessionId: sessionID, TaskId: string(taskID)})
	if status.Code(err) == codes.NotFound {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, fmt.Errorf("reading task %s in kagent Session %s: %w", taskID, sessionID, err)
	}
	task, err := pbconv.FromProtoTask(response.GetStored().GetTask())
	if err != nil {
		return 0, nil, fmt.Errorf("decoding task %s: %w", taskID, err)
	}
	return response.GetStored().GetVersion(), task, nil
}

// sameContent reports whether a and b hold the same artifacts and metadata, which are what a status update event cannot change.
func sameContent(a, b *a2a.Task) bool {
	content := func(t *a2a.Task) (*a2apb.Task, error) {
		return pbconv.ToProtoTask(&a2a.Task{ID: a.ID, ContextID: a.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateWorking}, Artifacts: t.Artifacts, Metadata: t.Metadata})
	}
	x, errX := content(a)
	y, errY := content(b)
	return errX == nil && errY == nil && protolib.Equal(x, y)
}

// nextHistory is stored's history plus, for a new input, the previous reply and that input.
func nextHistory(stored *a2a.Task, input *a2a.Message, task *a2a.Task) []*a2a.Message {
	history := append([]*a2a.Message{}, stored.History...)
	if input == nil || containsMessage(history, input.ID) {
		return history
	}
	if previous := stored.Status.Message; previous != nil && !containsMessage(history, previous.ID) {
		history = append(history, previous)
	}
	return append(history, withTaskIDs(input, task))
}

// withTaskIDs returns msg stamped with task's IDs, as a2a's own server records a task's input.
func withTaskIDs(msg *a2a.Message, task *a2a.Task) *a2a.Message {
	m := *msg
	m.TaskID, m.ContextID = task.ID, task.ContextID
	return &m
}

func containsMessage(history []*a2a.Message, id string) bool {
	for _, m := range history {
		if m != nil && m.ID == id {
			return true
		}
	}
	return false
}

// sameStatus reports whether a and b are the same state with the same status message.
func sameStatus(a, b a2a.TaskStatus) bool {
	if a.State != b.State {
		return false
	}
	if a.Message == nil || b.Message == nil {
		return a.Message == b.Message
	}
	return a.Message.ID == b.Message.ID
}

// quiescent reports whether a task in state waits for its caller or has ended, which is when kagent expects it settled.
func quiescent(state a2a.TaskState) bool {
	return state.Terminal() || state == a2a.TaskStateInputRequired || state == a2a.TaskStateAuthRequired
}

// dispatchIDOf returns the dispatch ID checkpointd recorded on msg, or nil if it has none.
func dispatchIDOf(msg *a2a.Message) *string {
	if msg == nil {
		return nil
	}
	id, ok := msg.Metadata[dispatchMetadata].(string)
	if !ok || id == "" {
		return nil
	}
	return &id
}

// RecordCall copies the dispatch ID kagent's gateway sent with the current call onto msg, so it survives with msg in the event log.
func (p *RemoteTaskStore) RecordCall(ctx context.Context, msg *a2a.Message) {
	callCtx, ok := a2asrv.CallContextFrom(ctx)
	if !ok {
		return
	}
	values, ok := callCtx.ServiceParams().Get(dispatchHeader)
	if !ok || len(values) == 0 || values[0] == "" {
		return
	}
	if msg.Metadata == nil {
		msg.Metadata = make(map[string]any)
	}
	msg.Metadata[dispatchMetadata] = values[0]
}
