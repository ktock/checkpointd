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
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay/relaytest"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
)

// errGone stands for the caller's stop of a session that no longer exists, which the relay only returns.
var errGone = errors.New("session no longer exists")

// TestRunCanceledTask_StopsWhenSessionGone confirms compensation stops at the alive check that finds the session gone, instead of running another turn.
func TestRunCanceledTask_StopsWhenSessionGone(t *testing.T) {
	turns := 0
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		turns++
		if turns == 1 {
			// a calls b, whose answer the cancellation replaces.
			return relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "help"), nil
		}
		// a answers its caller after the canceled answer, which would get its cancel turn next.
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "more?"), nil
	}}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Error("b ran, though the cancellation replaces its answer")
		return relaytest.ReplyFrom(in, "b", "a", "ok"), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	// The session runs its first turn, its task is then canceled, and it is gone after the first compensation turn.
	checks := 0
	alive := func(context.Context) error {
		checks++
		switch checks {
		case 1:
			return nil
		case 2:
			return ErrTaskCanceled
		default:
			return errGone
		}
	}
	if _, err := (Relayer{Controller: c, Log: el}).Run(ctx, s, s.Message, &recordingPublisher{}, alive); !errors.Is(err, errGone) {
		t.Fatalf("Run = %v, want it to stop once the session is gone", err)
	}
	if turns != 2 {
		t.Errorf("a ran %d turns, want 2, since the compensation stops before a's cancel turn", turns)
	}
}
