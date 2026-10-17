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
	"context"
	"errors"
	"fmt"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	"github.com/ktock/checkpointd/internal/hop"
)

// maxCancellationTurn bounds how many turns a canceled task's compensation may exchange before its session is rewound, and -1 lets it finish.
var maxCancellationTurn = -1

// SetMaxCancellationTurn sets how many turns a canceled task's compensation may exchange before its session is rewound, and -1 lets it finish.
func SetMaxCancellationTurn(n int) {
	maxCancellationTurn = n
}

// ErrTaskCanceled is the caller's alive error that the session's current task has a cancellation request its relay loop has to serve.
var ErrTaskCanceled = errors.New("relay: current task canceled")

// runCanceledTask serves the cancellation request of the session's current task, given res, the hop its relay loop holds.
// A client's message that was never delivered is dropped, and the task then ends at once when its first agent has no task, and a task that already ended keeps its end.
// Otherwise the next call or reply between agents is replaced with the cancellation, and every later turn is delivered as the task's compensation until the first agent answers.
// That answer gets the first agent's AgentExecutor.Cancel as a turn of its own, and a task that waits for input is the case whose compensation has no turns.
// The task ends canceled once the handler answers, and the session is rewound instead once the compensation exchanged maxCancellationTurn turns.
func runCanceledTask(ctx context.Context, b backend, s Session, res *hop.Envelope) (*hop.Envelope, error) {
	status, err := b.taskStatus(ctx, s)
	if err != nil {
		return nil, err
	}
	if res.From == CheckpointdIdentity {
		// The client's message was never delivered, so the session drops it.
		if !status.AgentHasTask {
			// A first agent with no task has nothing to cancel, and the task's end is the answer.
			return nil, endTask(ctx, b, s, a2a.TaskStateCanceled)
		}
		if status.State().Terminal() {
			// The task already ended, so its end stands, and the answer is the task.
			return nil, nil
		}
		// The dropped message was a follow-up, so the first agent waits between turns, and it gets the cancellation as any waiting task does.
		res = &hop.Envelope{From: s.Agent, Reply: true}
	}
	turns, recorded, handled := status.Compensation.Turns, status.Compensation.Recorded, status.Compensation.Handled
	if IsTerminalReply(res) {
		if status.State().Terminal() {
			// The first agent answered before any agent learned of the cancellation, or the task already ended, so its end stands, which the caller publishes.
			return res, nil
		}
	}
	// A recorded cancellation that no turn followed was never delivered, since a crash came first.
	answered := recorded && turns > 0
	for {
		if IsTerminalReply(res) {
			// A compensation turn may have given the first agent its task, so the log is read again.
			status, err := b.taskStatus(ctx, s)
			if err != nil {
				return nil, err
			}
			if handled || !status.AgentHasTask {
				// A first agent with no task has nothing to cancel, and the task's end is the answer.
				return nil, endTask(ctx, b, s, a2a.TaskStateCanceled)
			}
			// The first agent gets the cancellation as a turn of its own, which delivers it to the task if nothing did yet.
			res, answered, handled = &hop.Envelope{From: CheckpointdIdentity, To: s.Agent, TaskID: a2a.TaskID(s.TaskID), Cancel: true}, true, true
		}
		if maxCancellationTurn >= 0 && turns >= maxCancellationTurn {
			utils.Infof("session %s: the canceled task %s exchanged %d turns, so the session is rewound", s.ID, s.TaskID, turns)
			return nil, endTask(ctx, b, s, a2a.TaskStateCanceled)
		}
		next := res
		if !recorded && (res.Cancel || isBetweenAgents(res)) {
			// The cancellation is recorded before it is delivered, so a resumed relay loop never delivers it twice.
			if err := appendRecord(ctx, b, s, Record{Compensating: a2a.TaskID(s.TaskID)}); err != nil {
				return nil, err
			}
			recorded = true
		}
		if !answered && isBetweenAgents(res) {
			next, answered = CanceledAnswer(res), true
		}
		utils.Debugf("relaying %s -> %s for the canceled task", next.From, next.To)
		out, err := execA2A(ctx, b.c, b.el, harnessOf(s, next.To), ActorID(s.ID, next.To), s.ID, next)
		if err != nil {
			return nil, err
		}
		res = out
		// A compensation turn's answer is judged as any other, so an answer a2a doesn't allow fails the task.
		if err := b.judge(ctx, s, res); err != nil {
			return nil, err
		}
		if answered {
			turns++
		}
		// The cancellation stays requested until the task ends, so only another request or an error stops the compensation.
		if err := b.alive(ctx); err != nil && !errors.Is(err, ErrTaskCanceled) {
			return res, err
		}
	}
}

// endTask ends the session's current task with state, which is the task's only end record.
// The session then waits for its first agent's next message, and checkpointd ignores what a turn left unfinished later answers.
func endTask(ctx context.Context, b backend, s Session, state a2a.TaskState) error {
	ctx = context.WithoutCancel(ctx)
	if err := appendRecord(ctx, b, s, Record{TaskEnded: a2a.TaskID(s.TaskID), State: state}); err != nil {
		return fmt.Errorf("ending task %s of session %s: %w", s.TaskID, s.ID, err)
	}
	// The caller publishes the end.
	return nil
}

// isBetweenAgents reports whether res is an agent's call or reply to another agent, as opposed to its report to itself.
func isBetweenAgents(res *hop.Envelope) bool {
	isSelfReport := res.Reply && res.To == res.From
	return !isSelfReport && !IsTerminalReply(res) && res.From != CheckpointdIdentity
}

// CanceledAnswer is the called agent's reply that tells the waiting caller of res, a call or a reply, that its task was canceled.
func CanceledAnswer(res *hop.Envelope) *hop.Envelope {
	task := &a2a.Task{ID: a2a.NewTaskID(), ContextID: a2a.NewContextID(), Status: a2a.TaskStatus{State: a2a.TaskStateCanceled}}
	if msg := res.Data.Message; msg != nil {
		if msg.TaskID != "" {
			task.ID = msg.TaskID
		}
		if msg.ContextID != "" {
			task.ContextID = msg.ContextID
		}
	}
	if replied := res.Data.Task; replied != nil {
		if replied.ID != "" {
			task.ID = replied.ID
		}
		if replied.ContextID != "" {
			task.ContextID = replied.ContextID
		}
	}
	from, to := res.To, res.From
	if res.Reply {
		from, to = res.From, res.To
	}
	return &hop.Envelope{From: from, To: to, Reply: true, Correlation: res.Correlation, Data: hop.Data{Task: task, Type: hop.DataTypeTask}}
}
