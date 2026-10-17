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
	"slices"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aevent"
)

// The functions here keep a task as a2a-go's own server and store do, for the built-in task store.

// newTask returns task taskID of context contextID in submitted state with input as its history, as an a2a-go agent starts a task.
func newTask(contextID string, taskID a2a.TaskID, input *a2a.Message) *a2a.Task {
	task := a2a.NewSubmittedTask(a2a.TaskInfo{TaskID: taskID, ContextID: contextID}, input)
	if input == nil {
		// A task published before any input was taken has no history yet.
		task.History = nil
	}
	return task
}

// addInput returns task with input appended to its history, as a2a-go's server records a task's next message.
// A message the history already holds is not added again, so a repeated call changes nothing.
func addInput(task *a2a.Task, input *a2a.Message) *a2a.Task {
	if input == nil || slices.ContainsFunc(task.History, func(m *a2a.Message) bool { return m != nil && m.ID == input.ID }) {
		return task
	}
	next := *task
	next.History = append(slices.Clone(task.History), input)
	return &next
}

// applyStatus returns stored with update and the agent's artifacts applied, as a2a-go's server applies a status update.
// The previous status message moves into the history, and a task that ended is never changed.
// A status equal to the stored one changes only the artifacts and metadata, so a repeated call changes nothing more.
func applyStatus(stored *a2a.Task, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) (*a2a.Task, error) {
	if stored.Status.State.Terminal() {
		return stored, nil
	}
	next := *stored
	if !sameStatus(stored.Status, update.Status) {
		applied, err := a2aevent.ApplyStatusUpdate(stored, &a2a.TaskStatusUpdateEvent{TaskID: stored.ID, ContextID: stored.ContextID, Status: update.Status, Metadata: update.Metadata})
		if err != nil {
			return nil, err
		}
		next = *applied
	}
	if artifacts != nil {
		next.Artifacts = artifacts
	}
	return &next, nil
}

// sameStatus reports whether a and b are the same status, by state and message.
func sameStatus(a, b a2a.TaskStatus) bool {
	return a.State == b.State && messageID(a.Message) == messageID(b.Message)
}

// messageID returns m's ID, or empty for no message.
func messageID(m *a2a.Message) string {
	if m == nil {
		return ""
	}
	return m.ID
}

// trimHistory returns task with only the last historyLength messages of its history, as a2a-go's GetTask does.
// No length keeps the whole history, and a length of 0 or less keeps none.
func trimHistory(task *a2a.Task, historyLength *int) *a2a.Task {
	if historyLength == nil {
		return task
	}
	next := *task
	switch n := *historyLength; {
	case n <= 0:
		next.History = []*a2a.Message{}
	case n < len(task.History):
		next.History = task.History[len(task.History)-n:]
	}
	return &next
}
