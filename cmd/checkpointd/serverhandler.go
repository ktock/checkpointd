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
	"fmt"
	"iter"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/ktock/checkpointd/cmd/checkpointd/session"
	"github.com/ktock/checkpointd/internal/kagent"
)

// serverRequestHandler is a2asrv.RequestHandler for one agent's /agents/{name}/ path, which does everything to a session through the SessionsManager.
type serverRequestHandler struct {
	agent string
	// sessions is the only way h reaches a session.
	sessions *session.SessionsManager
	// recorder records every session's task status.
	recorder session.Recorder
}

// SendMessage implements a2asrv.RequestHandler: starts a brand-new session if
// req.Message carries no TaskID, or delivers it as a continuation of an
// existing task if it does (see continueTask). Either way, this blocks until
// the relay loop reaches its first stopping point --
// req.Config.ReturnImmediately controls how early that stopping point is:
// unset/false waits for a terminal or interrupted state, true also stops at the
// first self-continuation report (TaskStateWorking/TaskStateSubmitted).
func (h *serverRequestHandler) SendMessage(ctx context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	if req == nil || req.Message == nil {
		return nil, a2a.ErrInvalidParams
	}
	returnImmediately := req.Config != nil && req.Config.ReturnImmediately
	if req.Message.TaskID != "" {
		return h.continueTask(ctx, req.Message, returnImmediately)
	}
	return h.startTask(ctx, req.Message, returnImmediately)
}

// tasks returns the recorder of h's task status.
func (h *serverRequestHandler) tasks() session.Recorder {
	return h.recorder
}

// harness returns the harness that runs h's agent in a session the request in ctx creates, which is the revision kagent pinned the session to, or empty for the agent's own.
func (h *serverRequestHandler) harness(ctx context.Context) string {
	if revision := kagent.Revision(ctx); revision != "" {
		return kagent.HarnessID(h.agent, revision)
	}
	return ""
}

// startTask starts msg as a brand-new task, durably recording it before
// returning, then serves it.
// A session is an A2A context, so a task of a context that already has a session is that session's next task.
func (h *serverRequestHandler) startTask(ctx context.Context, msg *a2a.Message, returnImmediately bool) (a2a.SendMessageResult, error) {
	if h.sessions.Draining() {
		return nil, fmt.Errorf("checkpointd instance %s is draining for scale-in, not accepting new sessions: %w", h.sessions.PodName(), a2a.ErrInvalidRequest)
	}
	h.tasks().RecordCall(ctx, msg)
	if msg.ContextID == "" {
		// An A2A server generates the context of a message that has none.
		msg.ContextID = a2a.NewContextID()
	}
	// A context's first task creates its session, and every later task continues it, as a follow-up message continues a task.
	return h.sessions.Deliver(ctx, msg.ContextID, h.agent, h.harness(ctx), msg, returnImmediately, h.tasks())
}

// continueTask delivers msg -- which carries an existing TaskID -- to that
// task as a genuine A2A multi-turn continuation: CORE-SEND-002 (reject a
// terminal task), CORE-MULTI-006 (reject a mismatching contextId), and
// CORE-MULTI-005 (infer contextId from the task when the client omits it)
// are all enforced here, before the session serves the message.
//
// The task's session is its context, which TaskEnded returns.
func (h *serverRequestHandler) continueTask(ctx context.Context, msg *a2a.Message, returnImmediately bool) (a2a.SendMessageResult, error) {
	ended, sessionID, err := h.sessions.TaskEnded(ctx, msg.TaskID, h.agent)
	if err != nil {
		return nil, err
	}
	if msg.ContextID != "" && msg.ContextID != sessionID {
		return nil, a2a.ErrInvalidParams
	}
	if ended {
		// The session decides again under its claim, so a task that ended since this check is refused there.
		return nil, a2a.ErrUnsupportedOperation
	}
	msg.ContextID = sessionID
	h.tasks().RecordCall(ctx, msg)
	return h.sessions.Deliver(ctx, sessionID, h.agent, h.harness(ctx), msg, returnImmediately, h.tasks())
}

// GetTask implements a2asrv.RequestHandler.
func (h *serverRequestHandler) GetTask(ctx context.Context, req *a2a.GetTaskRequest) (*a2a.Task, error) {
	if req == nil || req.ID == "" {
		return nil, a2a.ErrInvalidParams
	}
	reader, ok := h.tasks().(session.BuiltinTaskStore)
	if !ok {
		// An external task store such as kagent's is the one place a task is read.
		return nil, fmt.Errorf("getting a task is served by the task store: %w", a2a.ErrUnsupportedOperation)
	}
	return reader.Get(ctx, req.ID, h.agent, req.HistoryLength)
}

// ListTasks implements a2asrv.RequestHandler, scoped to tasks bootstrapped
// through h.agent specifically.
func (h *serverRequestHandler) ListTasks(ctx context.Context, req *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	reader, ok := h.tasks().(session.BuiltinTaskStore)
	if !ok {
		return nil, fmt.Errorf("listing tasks is served by the task store: %w", a2a.ErrUnsupportedOperation)
	}
	return reader.List(ctx, h.agent, req)
}

// CancelTask implements a2asrv.RequestHandler as a2a-go's own server does: it waits until the task ended and its task store holds the end, and returns the task only if it ended canceled.
// It records the task's cancellation request, which a relay loop of its session serves, so a running turn and its compensation finish first.
// A task that ended any other way, including one whose first agent answered before any agent learned of the cancellation, returns ErrTaskNotCancelable.
// A caller that stops waiting gets its context's error, while the cancellation still goes on.
func (h *serverRequestHandler) CancelTask(ctx context.Context, req *a2a.CancelTaskRequest) (*a2a.Task, error) {
	if req == nil || req.ID == "" {
		return nil, a2a.ErrInvalidParams
	}
	return h.sessions.RequestCancel(ctx, req.ID, h.agent, h.tasks())
}

// Contexts returns each A2A context whose session has not terminated, mapped to the session's first agent.
func (h *serverRequestHandler) Contexts(ctx context.Context) (map[string]string, error) {
	return h.sessions.Contexts(ctx)
}

// EndContext cancels the running task of agent's session for contextID and tears the session down.
// It reports false until the session terminated, which its owner or the termination loop finishes.
func (h *serverRequestHandler) EndContext(ctx context.Context, contextID, agent string) (bool, error) {
	return h.sessions.End(ctx, contextID, agent)
}

// endSession tears sessionID down, canceling any task it still runs.
// It reports false until the session terminated, which its owner or the termination loop finishes.
func (h *serverRequestHandler) endSession(ctx context.Context, sessionID string) (bool, error) {
	return h.sessions.End(ctx, sessionID, "")
}

// SendStreamingMessage implements a2asrv.RequestHandler.
func (h *serverRequestHandler) SendStreamingMessage(context.Context, *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return unsupportedEvents
}

// SubscribeToTask implements a2asrv.RequestHandler.
func (h *serverRequestHandler) SubscribeToTask(context.Context, *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return unsupportedEvents
}

// unsupportedEvents is the shared iter.Seq2[a2a.Event, error] body for every
// a2asrv.RequestHandler streaming method checkpointd doesn't implement.
func unsupportedEvents(yield func(a2a.Event, error) bool) {
	yield(nil, a2a.ErrUnsupportedOperation)
}

// GetTaskPushConfig implements a2asrv.RequestHandler.
func (h *serverRequestHandler) GetTaskPushConfig(context.Context, *a2a.GetTaskPushConfigRequest) (*a2a.PushConfig, error) {
	return nil, a2a.ErrPushNotificationNotSupported
}

// ListTaskPushConfigs implements a2asrv.RequestHandler.
func (h *serverRequestHandler) ListTaskPushConfigs(context.Context, *a2a.ListTaskPushConfigRequest) (*a2a.ListTaskPushConfigResponse, error) {
	return nil, a2a.ErrPushNotificationNotSupported
}

// CreateTaskPushConfig implements a2asrv.RequestHandler.
func (h *serverRequestHandler) CreateTaskPushConfig(context.Context, *a2a.PushConfig) (*a2a.PushConfig, error) {
	return nil, a2a.ErrPushNotificationNotSupported
}

// DeleteTaskPushConfig implements a2asrv.RequestHandler.
func (h *serverRequestHandler) DeleteTaskPushConfig(context.Context, *a2a.DeleteTaskPushConfigRequest) error {
	return a2a.ErrPushNotificationNotSupported
}

// GetExtendedAgentCard implements a2asrv.RequestHandler.
func (h *serverRequestHandler) GetExtendedAgentCard(context.Context, *a2a.GetExtendedAgentCardRequest) (*a2a.AgentCard, error) {
	return nil, a2a.ErrUnsupportedOperation
}

var _ a2asrv.RequestHandler = (*serverRequestHandler)(nil)
