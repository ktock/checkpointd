// Copyright 2026 Google LLC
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

// Package harness defines a common execution boundary and lifecycle hooks
// for interacting with agents, planners, or external gRPC services.
package harness

import (
	"context"

	"errors"
	"github.com/ktock/checkpointd/proto"
)

// Handler defines the streaming event hook callbacks for an execution turn.
type Handler interface {
	// OnMessage is invoked when the agent generates output content during its turn.
	OnMessage(ctx context.Context, execID string, step *proto.Step) error

	// OnComplete is invoked when the agent finishes its current execution turn.
	OnComplete(ctx context.Context, execID string) error
}

// ErrActorLost is wrapped by a harness's error for an actor that can never run again, such as one whose ActorTemplate was deleted.
// Retrying can't bring such an actor back, so checkpointd fails the task that needs it and ends its session.
var ErrActorLost = errors.New("actor lost for good")

// Harness represents a service capable of starting execution sessions.
//
// Single-writer expectation: the controller must ensure that at most one
// Execution exists per conversation id at a time. Harness implementations rely
// on this invariant -- for example, a harness that durably persists
// per-conversation state may use a last-write-wins store without
// compare-and-swap, which is correct only because there is a single writer per
// conversation.
type Harness interface {
	// Start initializes a new Execution session for a conversation. config
	// carries optional per-request configuration; it is opaque to the
	// controller and interpreted by the harness implementation.
	// resume is the committed state the conversation resumes from, which a harness with checkpoints checks the actor it starts against.
	Start(ctx context.Context, conversationID string, config []byte, resume ResumePoint) (Execution, error)
}

// ResumePoint is the committed state of a conversation that a start resumes from.
type ResumePoint struct {
	// Committed is the checkpoint ID the conversation's last committed turn recorded, or empty when none recorded one.
	Committed string
	// Incarnation is the token of the process Committed captured, or empty when the turn recorded none.
	Incarnation string
	// Earlier holds the checkpoint IDs committed before Committed, which a resume must never return to.
	Earlier []string
	// Pending reports whether a turn started after Committed is still uncommitted, whose own checkpoint may be newer.
	Pending bool
}

// Checkpoint names what a turn's checkpoint captured.
type Checkpoint struct {
	// ID names the checkpoint, or is empty for a harness without snapshots.
	ID string
	// Incarnation is the token of the process the checkpoint captured, or empty for a harness without one.
	Incarnation string
}

// Execution represents an active interactive session with an agent or planner.
type Execution interface {
	// Run executes the session and streams events to the provided Handler.
	// It blocks until the current turn completes or fails.
	Run(ctx context.Context, handler Handler) error

	// Queue enqueues new input steps to be processed in the next turn.
	Queue(ctx context.Context, steps ...*proto.Step) error

	// ID returns the unique execution session ID.
	ID() string

	// Checkpoint durably persists the state a future Start needs to resume
	// this conversation from the turn Run just completed, and returns the
	// checkpoint's ID, or empty for a harness without checkpoint IDs.
	Checkpoint(ctx context.Context) (Checkpoint, error)

	// Close cleanly releases all resources associated with the execution
	// session (e.g. connections). It carries no durability meaning -- use
	// Checkpoint for that -- and is safe to call regardless of whether
	// Checkpoint succeeded.
	Close(ctx context.Context) error
}
