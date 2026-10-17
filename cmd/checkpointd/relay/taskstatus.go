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
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/proto"
)

// Stopping reports whether a task in state waits for its caller or has ended, which is when the task store must acknowledge it.
func Stopping(state a2a.TaskState) bool {
	return state.Terminal() || state == a2a.TaskStateInputRequired || state == a2a.TaskStateAuthRequired
}

// taskEvents returns the events of task taskID among a session's events.
// A task's events run from its first message up to the session's next task, since a session holds several tasks.
func taskEvents(events []*proto.StepEvent, taskID a2a.TaskID) []*proto.StepEvent {
	var out []*proto.StepEvent
	// A session's events start with its first task's message, so only a log written without one has events before any message.
	current := taskID
	for _, ev := range events {
		if _, ok := parseRecord(ev); ok {
			// How a relay loop ran a task is no task's history.
			continue
		}
		if env, ok := hop.Parse(NewestText(ev.Steps)); ok && IsInput(ev) && env.From == CheckpointdIdentity {
			current = env.TaskID
			if current == "" {
				// A message logged before checkpointd assigned task IDs belongs to the session's only task.
				current = taskID
			}
		}
		if current != taskID {
			continue
		}
		out = append(out, ev)
	}
	return out
}

// Phase is how far a task got, as its session's log records it.
type Phase int

const (
	// PhaseUnsent means the task's first message was not delivered yet.
	PhaseUnsent Phase = iota
	// PhasePending means the first message was delivered, and the first agent has not answered yet.
	PhasePending
	// PhaseMessage means the first agent answered with a plain message, so no A2A task exists.
	PhaseMessage
	// PhaseTask means the first agent replied with the task, checkpointd ended it, or its compensation started, so the task has a status.
	PhaseTask
)

// Status is the status of a task as its session's log records it, which is the only status checkpointd decides from and publishes.
type Status struct {
	// Update is the task's status as an update event.
	Update *a2a.TaskStatusUpdateEvent
	// Artifacts are the task's artifacts.
	Artifacts []*a2a.Artifact
	// Phase is how far the task got.
	Phase Phase
	// AgentHasTask reports whether the first agent replied with the task checkpointd assigned, so an A2A task exists at the agent.
	AgentHasTask bool
	// Compensation is how far the canceled task's compensation got.
	Compensation Compensation
	// Input is the newest client message the task took, or its first message before any was delivered.
	Input *a2a.Message
}

// Compensation is how far a canceled task's compensation got, which the log records so a resumed relay loop neither delivers the cancellation twice nor loses count.
type Compensation struct {
	// Recorded reports whether the cancellation was recorded, which happens before it is delivered.
	Recorded bool
	// Handled reports whether the first agent got its cancel turn since.
	Handled bool
	// Turns is how many turns were delivered since.
	Turns int
}

// State returns the task's state.
func (d Status) State() a2a.TaskState {
	return d.Update.Status.State
}

// deriveStatus returns the status of task taskID of session s, which is its first agent's own latest report of the task with the ends checkpointd records.
// The harness builds every task-shaped reply of an agent as a2a-go's server stores the agent's task, so the relay takes that report verbatim and infers nothing from a reply's shape.
// Each field is one lookup of the task's log, and only checkpointd's own records change what the agent reported.
func deriveStatus(events []*proto.StepEvent, taskID a2a.TaskID, s Session) Status {
	l := readTaskLog(events, taskID)
	d := Status{Update: &a2a.TaskStatusUpdateEvent{TaskID: taskID, ContextID: s.ID, Status: a2a.TaskStatus{State: a2a.TaskStateSubmitted}}}
	var first *a2a.Message
	if s.Message != nil && s.TaskID == string(taskID) {
		first = s.Message.Data.Message
	}
	d.Input = l.input(taskID, first)
	d.Compensation = l.compensation()
	if task := l.agentTask(s, taskID); task != nil {
		d.AgentHasTask = true
		d.Update.Status, d.Update.Metadata, d.Artifacts = task.Status, task.Metadata, task.Artifacts
	}
	switch {
	case l.ended != nil:
		// checkpointd ended the task, which only an agent report of that same end keeps the agent's message for.
		d.Update.Status = endStatus(d.Update.Status, l.ended.State)
	case d.Compensation.Recorded:
		// A canceled task ends only once its compensation ends, so no agent report during the compensation is the task's end.
		d.Update.Status.State = a2a.TaskStateWorking
	}
	switch {
	case d.AgentHasTask || l.ended != nil || d.Compensation.Recorded:
		d.Phase = PhaseTask
	case l.answeredWithMessage(s):
		d.Phase = PhaseMessage
	case l.delivered(taskID):
		d.Phase = PhasePending
	}
	return d
}

// endStatus returns the status checkpointd's end of a task with state sets over agent, the agent's latest report, which stands only when it already reports that end.
func endStatus(agent a2a.TaskStatus, state a2a.TaskState) a2a.TaskStatus {
	if agent.State == state {
		return agent
	}
	return a2a.TaskStatus{State: state}
}

// taskLog is a session's events with what belongs to one task marked, from which every fact of the task's status is one lookup.
type taskLog struct {
	events []*proto.StepEvent
	// ofTask holds the task's own events, which are no records of checkpointd and no events of the session's other tasks.
	ofTask map[*proto.StepEvent]bool
	// end is the index of the task's TaskEnded record, or the number of events while the task has not ended.
	end int
	// ended is the task's TaskEnded record, or nil while the task has not ended.
	ended *Record
	// compensating is the index of the task's Compensating record, or -1 when the task was never canceled.
	compensating int
}

// readTaskLog marks task taskID's events and records among a session's events.
func readTaskLog(events []*proto.StepEvent, taskID a2a.TaskID) taskLog {
	l := taskLog{events: events, ofTask: map[*proto.StepEvent]bool{}, end: len(events), compensating: -1}
	for _, ev := range taskEvents(events, taskID) {
		l.ofTask[ev] = true
	}
	for i, ev := range events {
		r, ok := parseRecord(ev)
		switch {
		case !ok:
		case r.Compensating == taskID && l.compensating < 0:
			l.compensating = i
		case r.TaskEnded == taskID && l.ended == nil:
			// The first end is the task's only one.
			l.end, l.ended = i, &r
		}
	}
	return l
}

// each calls f with every envelope of the task logged before the task's end, in order, and with whether it was an input delivered to an agent.
func (l taskLog) each(f func(env *hop.Envelope, input bool)) {
	for _, ev := range l.events[:l.end] {
		if !l.ofTask[ev] {
			continue
		}
		if env, ok := hop.Parse(NewestText(ev.Steps)); ok {
			f(env, IsInput(ev))
		}
	}
}

// agentTask returns the first agent's latest report of task taskID, which is its latest task-shaped reply under the assigned ID to the task's caller or to itself.
// A reply to another agent answers that agent's call, so it is never this task's report.
func (l taskLog) agentTask(s Session, taskID a2a.TaskID) *a2a.Task {
	var task *a2a.Task
	l.each(func(env *hop.Envelope, input bool) {
		if !input && isTaskReport(env, s, taskID) {
			task = env.Data.Task
		}
	})
	return task
}

// isTaskReport reports whether env is the first agent's task-shaped reply under task taskID to the task's caller or to itself.
func isTaskReport(env *hop.Envelope, s Session, taskID a2a.TaskID) bool {
	return env.From == s.Agent && env.Data.Type == hop.DataTypeTask && env.Data.Task != nil && env.Data.Task.ID == taskID && (IsTerminalReply(env) || env.To == env.From)
}

// input returns the newest client message delivered to task taskID, or first, the task's first message, before any was delivered.
func (l taskLog) input(taskID a2a.TaskID, first *a2a.Message) *a2a.Message {
	in := first
	l.each(func(env *hop.Envelope, input bool) {
		if input && env.From == CheckpointdIdentity && env.TaskID == taskID && env.Data.Message != nil {
			in = env.Data.Message
		}
	})
	return in
}

// delivered reports whether a client's message of task taskID reached the task's first agent.
func (l taskLog) delivered(taskID a2a.TaskID) bool {
	found := false
	l.each(func(env *hop.Envelope, input bool) {
		found = found || (input && env.From == CheckpointdIdentity && env.TaskID == taskID)
	})
	return found
}

// answeredWithMessage reports whether the first agent's latest reply to the task's caller is a plain message.
func (l taskLog) answeredWithMessage(s Session) bool {
	var last *hop.Envelope
	l.each(func(env *hop.Envelope, input bool) {
		if !input && env.From == s.Agent && IsTerminalReply(env) {
			last = env
		}
	})
	return last != nil && last.Data.Type == hop.DataTypeMessage
}

// compensation returns how far the task's compensation got: whether it was recorded, the inputs delivered since, and whether one of them was the cancel turn.
func (l taskLog) compensation() Compensation {
	c := Compensation{Recorded: l.compensating >= 0}
	if !c.Recorded {
		return c
	}
	for _, ev := range l.events[l.compensating+1 : max(l.end, l.compensating+1)] {
		if !l.ofTask[ev] || !IsInput(ev) {
			continue
		}
		if env, ok := hop.Parse(NewestText(ev.Steps)); ok {
			// Every turn delivered since the cancellation was recorded counts toward --max-cancellation-turn.
			c.Turns++
			c.Handled = c.Handled || env.Cancel
		}
	}
	return c
}
