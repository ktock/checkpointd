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

package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/google/uuid"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay/relaytest"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/proto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewestText_TakesLastNotFirstMatch(t *testing.T) {
	steps := []*proto.Step{relaytest.TextStep("old"), relaytest.TextStep("new")}
	if got := NewestText(steps); got != "new" {
		t.Errorf("NewestText = %q, want %q", got, "new")
	}
	// stepText takes the opposite (first match): actor-log events can
	// bundle forwarded history ahead of the real new message, so
	// newestText can't reuse it.
	if got := stepText(steps); got != "old" {
		t.Errorf("stepText = %q, want %q", got, "old")
	}
}

// flakyHarness fails its first `failures` turns (regardless of which
// conversation), then delegates to respond -- for exercising retryExec's
// retry-on-transient-failure path. Failures are counted on the harness, not
// the execution, since (matching a real harness) Start hands back a fresh
// execution on every Controller.Exec call/retry.
type flakyHarness struct {
	mu       sync.Mutex
	failures int
	respond  func(in *hop.Envelope) (*hop.Envelope, error)
}

func (h *flakyHarness) Start(ctx context.Context, conversationID string, config []byte, resume harness.ResumePoint) (harness.Execution, error) {
	return &flakyExecution{harness: h, id: "exec-" + conversationID}, nil
}

type flakyExecution struct {
	harness *flakyHarness
	id      string
	pending []*proto.Step
}

func (e *flakyExecution) ID() string { return e.id }

func (e *flakyExecution) Queue(ctx context.Context, steps ...*proto.Step) error {
	e.pending = append(e.pending, steps...)
	return nil
}

func (e *flakyExecution) Run(ctx context.Context, handler harness.Handler) error {
	e.harness.mu.Lock()
	if e.harness.failures > 0 {
		e.harness.failures--
		e.harness.mu.Unlock()
		return errors.New("simulated transient failure")
	}
	e.harness.mu.Unlock()

	in, _ := hop.Parse(NewestText(e.pending))
	out, err := e.harness.respond(in)
	if err != nil {
		return err
	}
	// Mirrors harness/runtime.go's Connect -- see fakeExecution.Run's
	// identical stamp for why.
	if in != nil && out != nil {
		out.StepID = in.StepID
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if err := handler.OnMessage(ctx, e.id, relaytest.TextStep(string(b))); err != nil {
		return err
	}
	return handler.OnComplete(ctx, e.id)
}

func (e *flakyExecution) Checkpoint(ctx context.Context) (harness.Checkpoint, error) { return harness.Checkpoint{}, nil }

func (e *flakyExecution) Close(ctx context.Context) error { return nil }

func TestRelay_FreshBootstrapAndRelay(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: passesBack(func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "from-a:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	})}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.EnvNew(a2a.MessageRoleUser, "b", "a", "from-b:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})

	got, _, err := testRelay(context.Background(), t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}
	if want := "from-b:from-a:seed"; got != want {
		t.Errorf("relay result = %q, want %q", got, want)
	}
}

// TestRelay_StateSurvivesRelayHop confirms driveRelayLoop forwards a hop's
// full Data (Message/State/Artifacts) to the next agent, not just its text --
// a receiving agent that depends on reading a relayed State would retry
// forever if it silently went missing. "a" stamps InputRequired on its
// reply to "b"; "b" echoes back whatever state it actually observed.
func TestRelay_StateSurvivesRelayHop(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: passesBack(func(in *hop.Envelope) (*hop.Envelope, error) {
		env := relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "")
		env.Data.Message = nil
		env.Data.Task = &a2a.Task{
			ID: in.TaskID,
			Status: a2a.TaskStatus{
				State:   a2a.TaskStateInputRequired,
				Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(relaytest.TextOf(relaytest.InMessage(in)))),
			},
		}
		env.Data.Type = hop.DataTypeTask
		return env, nil
	})}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		// in.Data.Task.Status.State directly, not a generic "effective
		// state" helper: in.Data.Task == nil unambiguously means no Task
		// task was ever replied with, i.e. TaskStateUnspecified.
		var state a2a.TaskState
		if in.Data.Task != nil {
			state = in.Data.Task.Status.State
		}
		env := relaytest.EnvNew(a2a.MessageRoleUser, "b", "a", "")
		env.Data.Message = nil
		env.Data.Task = &a2a.Task{
			ID: a2a.NewTaskID(),
			Status: a2a.TaskStatus{
				State:   a2a.TaskStateCompleted,
				Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("state-seen:"+string(state))),
			},
		}
		env.Data.Type = hop.DataTypeTask
		return env, nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})

	got, _, err := testRelay(context.Background(), t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}
	if want := "state-seen:TASK_STATE_INPUT_REQUIRED"; got != want {
		t.Errorf("relay result = %q, want %q -- State didn't survive the relay hop from a to b", got, want)
	}
}

// TestRelay_DataPartSurvivesRelayHop confirms driveRelayLoop forwards the
// sender's Message object verbatim, Parts included, rather than collapsing
// it to text -- a non-text DataPart reply (e.g.
// script/test-k8s/agents/long_wait's {"status":"pending"} convention)
// must survive the hop unchanged.
func TestRelay_DataPartSurvivesRelayHop(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: passesBack(func(in *hop.Envelope) (*hop.Envelope, error) {
		reply := relaytest.EnvNew(a2a.MessageRoleAgent, "a", "b", "")
		reply.Data.Message.Parts = a2a.ContentParts{a2a.NewDataPart(map[string]any{"status": "pending", "id": relaytest.TextOf(relaytest.InMessage(in))})}
		return reply, nil
	})}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		// Reports a mismatch as ordinary (wrong) reply text rather than an
		// error: an error here would make retryExec retry indefinitely (by
		// design -- see its own doc comment), hanging this test instead of
		// failing it if the bug this guards against ever recurs.
		data, ok := relaytest.InMessage(in).Parts[0].Data().(map[string]any)
		if !ok {
			return relaytest.EnvNew(a2a.MessageRoleUser, "b", "a", fmt.Sprintf("unexpected part content: %v", relaytest.InMessage(in).Parts[0])), nil
		}
		return relaytest.EnvNew(a2a.MessageRoleUser, "b", "a", fmt.Sprintf("status=%v id=%v", data["status"], data["id"])), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})

	got, _, err := testRelay(context.Background(), t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}
	if want := "status=pending id=seed"; got != want {
		t.Errorf("relay result = %q, want %q -- the DataPart didn't survive the relay hop from a to b", got, want)
	}
}

func TestRelay_SelfLoop(t *testing.T) {
	var calls int
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		// envReply, not envNew: it propagates the input's TaskID forward,
		// keeping every self-loop hop keyed to the same actor.
		// MessageRoleAgent matches what a real harness reply uses --
		// visitedActorsFromHistory only counts those as hops to clean up.
		if calls < 3 {
			reply := relaytest.EnvReply(in, a2a.MessageRoleAgent, "a", relaytest.TextOf(relaytest.InMessage(in)))
			reply.From = "a"
			return reply, nil
		}
		reply := relaytest.EnvReply(in, a2a.MessageRoleAgent, "", "final:"+relaytest.TextOf(relaytest.InMessage(in)))
		reply.From = "a"
		return reply, nil
	}}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})

	got, s, err := testRelay(context.Background(), t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}
	if want := "final:seed"; got != want {
		t.Errorf("relay result = %q, want %q", got, want)
	}
	if calls != 3 {
		t.Errorf("harness called %d times, want 3", calls)
	}
	_ = Relayer{Controller: c, Log: el}.DeleteActors(context.Background(), s)
	// "a" was visited 3 times (a self-loop), but is still exactly one
	// distinct actor for this session -- cleanup must delete it exactly once.
	if len(a.Deleted) != 1 {
		t.Errorf("DeleteActor called %d times for a self-looped agent, want 1", len(a.Deleted))
	}
}

// TestRelay_EventsBySessionID_RevisitedAgentNotDuplicated confirms
// EventsBySessionID returns each event exactly once, correctly interleaved
// via session_step, even when an agent (here, "a") is revisited within the
// same session. For this a->b->a scenario -- 3 hops, 2 events each (an
// input + a reply) -- that's exactly 6 events, not a double-counted 10.
// (Two adjacent entries can legitimately repeat the same text, since a
// relay forwards its predecessor's reply verbatim as the next agent's
// input -- asserting on count and order here, not unique text.)
func TestRelay_EventsBySessionID_RevisitedAgentNotDuplicated(t *testing.T) {
	var callsA int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		callsA++
		if callsA == 1 {
			return relaytest.ReplyFrom(in, "a", "b", "from-a1:"+relaytest.TextOf(relaytest.InMessage(in))), nil
		}
		return relaytest.ReplyFrom(in, "a", "", "from-a2:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "b", "a", "from-b:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})

	ctx := context.Background()
	_, s, err := testRelay(ctx, t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}

	events, err := el.EventsBySessionID(ctx, s.ID)
	if err != nil {
		t.Fatalf("EventsBySessionID: %v", err)
	}

	// One message per event via newestText -- the same convention
	// taskstore.go's GetTask uses, since a turn's own PENDING input event
	// legitimately bundles forwarded prior-turn text (see historySteps)
	// ahead of that turn's actual new message; taking the last is what
	// isolates it, not a workaround for this test.
	var texts []string
	for _, ev := range events {
		msg, ok := hop.Parse(NewestText(ev.Steps))
		if !ok {
			continue
		}
		texts = append(texts, relaytest.TextOf(relaytest.InMessage(msg)))
	}
	// 2 events per hop (a PENDING input + a COMPLETED reply) x 3 hops = 6,
	// not 10 -- the exact signature of the bug this guards against.
	want := []string{
		"seed", "from-a1:seed", // hop 1: a's input, a's reply
		"from-a1:seed", "from-b:from-a1:seed", // hop 2: b's input (a's reply, forwarded), b's reply
		"from-b:from-a1:seed", "from-a2:from-b:from-a1:seed", // hop 3: a's input (b's reply, forwarded), a's reply
	}
	if len(texts) != len(want) {
		t.Fatalf("EventsBySessionID returned %d events %v, want %d %v (agent a's conversation must not be double-counted for being visited twice)", len(texts), texts, len(want), want)
	}
	for i := range want {
		if texts[i] != want[i] {
			t.Errorf("EventsBySessionID texts = %v, want %v", texts, want)
			break
		}
	}
}

func TestRetryExec_RecoversFromTransientFailure(t *testing.T) {
	h := &flakyHarness{
		failures: 1,
		respond: func(in *hop.Envelope) (*hop.Envelope, error) {
			return relaytest.EnvNew(a2a.MessageRoleUser, "a", "", "ok:"+relaytest.TextOf(relaytest.InMessage(in))), nil
		},
	}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": h})

	got, _, err := testRelay(context.Background(), t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}
	if want := "ok:seed"; got != want {
		t.Errorf("relay result = %q, want %q", got, want)
	}
}

// TestRelay_TwoIndependentRunsDoNotShareAnActor is the regression test for
// the bug this design fixes: two independent checkpointd tasks (two separate
// event logs/stores, e.g. two separate checkpointd-server deployments) that
// both need to talk to "the same" target agent id must never resolve to the
// same underlying Substrate actor.
func TestRelay_TwoIndependentRunsDoNotShareAnActor(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.EnvNew(a2a.MessageRoleUser, "a", "", "done:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}

	c1, el1 := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	if _, _, err := testRelay(context.Background(), t, c1, el1, "a", "seed1"); err != nil {
		t.Fatalf("testRelay (run 1): %v", err)
	}

	c2, el2 := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	if _, _, err := testRelay(context.Background(), t, c2, el2, "a", "seed2"); err != nil {
		t.Fatalf("testRelay (run 2): %v", err)
	}

	if len(a.Starts) != 2 {
		t.Fatalf("harness Start called %d times, want 2", len(a.Starts))
	}
	if a.Starts[0] == a.Starts[1] {
		t.Errorf("two independent checkpointd runs both started the same actor %q for agent %q -- this is exactly the collision the fix prevents", a.Starts[0], "a")
	}
}

// TestRelay_CleansUpVisitedActorsOnSessionEnd confirms a task's end keeps every actor it visited, and the session's end deletes each of them.
func TestRelay_CleansUpVisitedActorsOnSessionEnd(t *testing.T) {
	// MessageRoleAgent, not MessageRoleUser: see TestRelay_SelfLoop for why.
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: passesBack(func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.EnvNew(a2a.MessageRoleAgent, "a", "b", "from-a:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	})}}
	b := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.EnvNew(a2a.MessageRoleAgent, "b", "a", "from-b:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})

	_, s, err := testRelay(context.Background(), t, c, el, "a", "seed")
	if err != nil {
		t.Fatalf("testRelay: %v", err)
	}
	if len(a.Deleted) != 0 || len(b.Deleted) != 0 {
		t.Fatalf("the task's end deleted actors %v and %v, want them kept for the context's next task", a.Deleted, b.Deleted)
	}

	_ = Relayer{Controller: c, Log: el}.DeleteActors(context.Background(), s)
	if len(a.Deleted) != 1 {
		t.Errorf("agent a: DeleteActor called %d times, want 1", len(a.Deleted))
	}
	if len(b.Deleted) != 1 {
		t.Errorf("agent b: DeleteActor called %d times, want 1", len(b.Deleted))
	}
	if len(a.Deleted) == 1 && len(a.Starts) == 1 && a.Deleted[0] != a.Starts[0] {
		t.Errorf("agent a: deleted actor %q, want the same id it was started with (%q)", a.Deleted[0], a.Starts[0])
	}
}

// TestRun_StopsWhenSessionTerminatesMidFlight confirms the relay loop stops at its next check once the caller's alive check reports a teardown recorded during a turn, instead of waiting for a final reply that might never come.
// The session's actors are then all deleted by DeleteActors, which the caller runs to tear the session down.
func TestRun_StopsWhenSessionTerminatesMidFlight(t *testing.T) {
	var terminating atomic.Bool
	aCalls, bCalls := 0, 0
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		aCalls++
		if aCalls == 2 {
			// Another replica records the teardown while this turn runs.
			terminating.Store(true)
		}
		// a keeps calling b, so a loop that missed the teardown would never stop.
		return relaytest.EnvNew(a2a.MessageRoleAgent, "a", "b", "from-a:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}}
	b := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		bCalls++
		return relaytest.EnvNew(a2a.MessageRoleAgent, "b", "a", "from-b:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "seed"))
	if err != nil {
		t.Fatal(err)
	}

	r := Relayer{Controller: c, Log: el}
	// The caller's stop is opaque to the relay, which only returns it.
	errStop := errors.New("the session stopped")
	check := func(context.Context) error {
		if terminating.Load() {
			return errStop
		}
		return nil
	}
	if _, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, check); !errors.Is(err, errStop) {
		t.Fatalf("Run = %v, want it to stop at the teardown", err)
	}
	if aCalls != 2 || bCalls != 1 {
		t.Errorf("a ran %d turns and b %d, want 2 and 1, since the loop stops right after the turn that saw the teardown", aCalls, bCalls)
	}
	if err := r.DeleteActors(ctx, s); err != nil {
		t.Fatal(err)
	}
	if len(a.Deleted) != 1 || len(b.Deleted) != 1 {
		t.Errorf("deleted a=%v b=%v, want each agent's actor deleted once", a.Deleted, b.Deleted)
	}
}

// TestCleanupActors_IncludesActorDispatchedButNeverReplied confirms an
// actor whose turn was interrupted before it ever replied still
// gets cleaned up.
func TestCleanupActors_IncludesActorDispatchedButNeverReplied(t *testing.T) {
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Fatal("agent a must never actually be invoked -- only its dispatch/reply records are simulated directly")
		return nil, nil
	}}}
	b := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Fatal("agent b must never actually be invoked -- only its dispatch record is simulated directly")
		return nil, nil
	}}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "seed")
	s, err := newTestSession(ctx, el, "a", bootstrap)
	if err != nil {
		t.Fatal(err)
	}

	actorA := ActorID(s.ID, "a")
	actorB := ActorID(s.ID, "b")
	// "a"'s turn was dispatched and completed normally (LogInputs, then a
	// reply, then the COMPLETED marker).
	if _, err := el.Append(ctx, &proto.StepEvent{
		ConversationId: actorA, AgentId: "a", SessionId: s.ID,
		Steps: []*proto.Step{InputStep("seed")}, State: proto.State_STATE_PENDING,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := el.Append(ctx, &proto.StepEvent{
		ConversationId: actorA, SessionId: s.ID,
		Steps: []*proto.Step{relaytest.TextStep("a's reply")}, State: proto.State_STATE_PENDING,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := el.Append(ctx, &proto.StepEvent{
		ConversationId: actorA, SessionId: s.ID, State: proto.State_STATE_COMPLETED,
	}); err != nil {
		t.Fatal(err)
	}
	// "b"'s turn was dispatched (LogInputs committed, exactly as
	// Controller.Exec does before ever running the harness) but its own
	// relay hop was interrupted before it ever replied.
	if _, err := el.Append(ctx, &proto.StepEvent{
		ConversationId: actorB, AgentId: "b", SessionId: s.ID,
		Steps: []*proto.Step{InputStep("from a")}, State: proto.State_STATE_PENDING,
	}); err != nil {
		t.Fatal(err)
	}

	actors, err := visitedActorsFromHistory(ctx, backend{c: c, el: el}, s)
	if err != nil {
		t.Fatalf("visitedActorsFromHistory: %v", err)
	}
	if actors[actorA] != "a" {
		t.Errorf("visitedActorsFromHistory missing/wrong entry for a: %v", actors)
	}
	if actors[actorB] != "b" {
		t.Errorf("visitedActorsFromHistory missing actor b (dispatched but never replied): %v", actors)
	}

	cleanupActors(ctx, backend{c: c, el: el}, s)
	if len(a.Deleted) != 1 {
		t.Errorf("agent a: DeleteActor called %d times, want 1", len(a.Deleted))
	}
	if len(b.Deleted) != 1 {
		t.Errorf("agent b: DeleteActor called %d times, want 1 -- it was dispatched to but never replied, and must still be cleaned up, not leaked", len(b.Deleted))
	}
}

// TestCleanupActors_IncludesActorsCreatedBeforeTheirFirstEvent confirms cleanup deletes the actors a cancellation stopped before their first input was logged.
func TestCleanupActors_IncludesActorsCreatedBeforeTheirFirstEvent(t *testing.T) {
	newHarness := func() *relaytest.FakeDeleterHarness {
		return &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
			t.Fatal("no agent is invoked, since only the event log is simulated")
			return nil, nil
		}}}
	}
	a, b := newHarness(), newHarness()
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "seed")

	// The owner's actor was canceled during its first start, so the session logged nothing.
	s, err := newTestSession(ctx, el, "a", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	cleanupActors(ctx, backend{c: c, el: el}, s)
	if !slices.Equal(a.Deleted, []string{ActorID(s.ID, "a")}) || len(b.Deleted) != 0 {
		t.Errorf("deleted a=%v b=%v, want only the owner's unlogged actor", a.Deleted, b.Deleted)
	}

	// The owner replied to b, and b's actor was canceled during its first start.
	a.Deleted = nil
	s, err = newTestSession(ctx, el, "a", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := json.Marshal(relaytest.EnvNew(a2a.MessageRoleAgent, "a", "b", "for b"))
	if err != nil {
		t.Fatal(err)
	}
	actorA := ActorID(s.ID, "a")
	for _, ev := range []*proto.StepEvent{
		{ConversationId: actorA, AgentId: "a", SessionId: s.ID, Steps: []*proto.Step{InputStep("seed")}, State: proto.State_STATE_PENDING},
		{ConversationId: actorA, SessionId: s.ID, Steps: []*proto.Step{relaytest.TextStep(string(reply))}, State: proto.State_STATE_PENDING},
		{ConversationId: actorA, SessionId: s.ID, State: proto.State_STATE_COMPLETED},
	} {
		if _, err := el.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	cleanupActors(ctx, backend{c: c, el: el}, s)
	if !slices.Equal(a.Deleted, []string{actorA}) || !slices.Equal(b.Deleted, []string{ActorID(s.ID, "b")}) {
		t.Errorf("deleted a=%v b=%v, want a's actor and b's unlogged actor", a.Deleted, b.Deleted)
	}
}

// TestEstablishRelayState_ResumesTerminalReplyLoggedButNotCompleted confirms
// establishRelayState checks lastStep.State, not just isTerminalReply(last):
// a single-hop conversation whose agent already produced its own terminal
// reply, but where checkpointd crashed between commit's own per-step
// LogOutputs call and the turn's terminal COMPLETED marker, must retry that
// agent's own turn (using lastStep's own empty AgentId to know it's
// last.From's turn, not last.To's -- there is no last.To for a terminal
// reply) rather than wrongly treating the not-yet-durable reply as done.
func TestEstablishRelayState_ResumesTerminalReplyLoggedButNotCompleted(t *testing.T) {
	// canonicalReply is what "a"'s harness deterministically returns for
	// bootstrap's own StepID -- standing in for a real harness's own
	// exactly-once redelivery guarantee (once Checkpoint has durably
	// persisted a turn, redelivering its own StepID always returns the
	// exact same cached output, even across a process restart -- see
	// harness/runtime.go's own lastInputID/lastOutput). fakeHarness has no
	// such cache itself, and a2a.NewMessage mints a fresh random ID on
	// every call, so this test builds the reply's Message once, with a
	// fixed ID, and returns a copy of it deterministically instead, to
	// correctly simulate that guarantee holding.
	canonicalReply := &a2a.Message{ID: "reply-1", Role: a2a.MessageRoleAgent, Parts: a2a.ContentParts{a2a.NewTextPart("done")}}
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		msg := *canonicalReply
		return &hop.Envelope{From: "a", To: "", StepID: in.StepID, Data: hop.Data{Message: &msg, Type: hop.DataTypeMessage}}, nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "seed")
	bootstrap.StepID = "step-1"
	s := Session{ID: "sess-1", TaskID: "task-sess-1", Agent: "a", Message: bootstrap}
	actorID := ActorID(s.ID, "a")
	b := backend{c: c, el: el, pub: &recordingPublisher{}, alive: alive}
	bIn, err := json.Marshal(bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	// "a"'s own actor received bootstrap as input (LogInputs, AgentId set).
	if _, err := el.Append(ctx, &proto.StepEvent{
		ConversationId: actorID,
		SessionId:      s.ID,
		AgentId:        "a",
		Steps:          []*proto.Step{InputStep(string(bIn))},
		State:          proto.State_STATE_PENDING,
	}); err != nil {
		t.Fatal(err)
	}

	replyMsg := *canonicalReply
	reply := &hop.Envelope{From: "a", To: "", StepID: bootstrap.StepID, Data: hop.Data{Message: &replyMsg, Type: hop.DataTypeMessage}}
	bOut, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	// "a"'s own reply got as far as one of commit's own per-step outputs
	// (PENDING, no AgentId) -- but the crash happened before the terminal
	// COMPLETED marker.
	if _, err := el.Append(ctx, &proto.StepEvent{
		ConversationId: actorID,
		SessionId:      s.ID,
		Steps:          []*proto.Step{relaytest.TextStep(string(bOut))},
		State:          proto.State_STATE_PENDING,
	}); err != nil {
		t.Fatal(err)
	}

	res, err := establishRelayState(ctx, b, s)
	if err != nil {
		t.Fatalf("establishRelayState: %v", err)
	}
	if got, want := relaytest.TextOf(relaytest.InMessage(res)), "done"; got != want {
		t.Errorf("res text = %q, want %q", got, want)
	}
	if !IsTerminalReply(res) {
		t.Errorf("res.To = %q, want terminal (empty)", res.To)
	}

	// The turn must now be durably COMPLETED in the event log -- not left
	// exactly as it was, which would mean establishRelayState wrongly
	// treated the not-yet-durable reply as already done.
	events, err := el.Events(ctx, actorID)
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.State != proto.State_STATE_COMPLETED {
		t.Errorf("last event state = %v, want STATE_COMPLETED", last.State)
	}

	// s.lastHop -- what continueRelayLoop's own "is this session paused
	// for external continuation" check (and anything else scoped by
	// EventsBySessionID) actually reads -- must see this same turn's real
	// reply and completion, not fall back to an earlier, stale
	// session-tagged event because establishRelayState's own retryExec
	// call forgot to set SessionId on the events its retried turn logs.
	lastHopEnv, lastHopStep, _, err := lastHop(ctx, b, s)
	if err != nil {
		t.Fatalf("lastHop: %v", err)
	}
	if lastHopEnv == nil {
		t.Fatal("lastHop returned nil -- the retried turn's own events are invisible to this session-scoped lookup")
	}
	if !IsTerminalReply(lastHopEnv) {
		t.Errorf("lastHop's own last.To = %q, want terminal (empty)", lastHopEnv.To)
	}
	if lastHopStep.State != proto.State_STATE_COMPLETED {
		t.Errorf("lastHop's own lastStep.State = %v, want STATE_COMPLETED", lastHopStep.State)
	}
}

// flakyDeleterHarness fails its first deletion of each actor, as Substrate does for an actor that is still starting.
type flakyDeleterHarness struct {
	*relaytest.FakeDeleterHarness
	mu     sync.Mutex
	failed map[string]bool
}

func (h *flakyDeleterHarness) DeleteActor(ctx context.Context, actorID string) error {
	h.mu.Lock()
	first := !h.failed[actorID]
	h.failed[actorID] = true
	h.mu.Unlock()
	if first {
		return errors.New("failed to read sandbox record during terminate")
	}
	return h.FakeDeleterHarness.DeleteActor(ctx, actorID)
}

// TestDeleteActor_RetriesFailedDeletion confirms an actor whose deletion fails is deleted by a retry.
func TestDeleteActor_RetriesFailedDeletion(t *testing.T) {
	h := &flakyDeleterHarness{FakeDeleterHarness: &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{}}, failed: map[string]bool{}}
	c, _ := relaytest.NewController(t, map[string]harness.Harness{"b": h})
	deleteActor(context.Background(), c, "actor-b", "b")
	if !slices.Equal(h.Deleted, []string{"actor-b"}) {
		t.Errorf("deleted %v, want actor-b deleted by the retry", h.Deleted)
	}
}

// TestExecA2A_IgnoresStaleReply confirms a reply to a turn the actor left pending is ignored, and the new message is delivered right after it.
func TestExecA2A_IgnoresStaleReply(t *testing.T) {
	var got []string
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		got = append(got, relaytest.TextOf(relaytest.InMessage(in)))
		return relaytest.ReplyFrom(in, "b", "a", "answer:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"b": b})
	ctx := context.Background()
	actor := ActorID("s-1", "b")
	stale := relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "old")
	stale.StepID = "step-old"
	if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: actor, AgentId: "b", SessionId: "s-1", Steps: []*proto.Step{InputStep(relaytest.MustJSON(t, stale))}, State: proto.State_STATE_PENDING}); err != nil {
		t.Fatal(err)
	}

	msg := relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "new")
	reply, err := execA2A(ctx, c, el, "b", actor, "s-1", msg)
	if err != nil {
		t.Fatal(err)
	}
	if reply.StepID != msg.StepID || relaytest.TextOf(relaytest.InMessage(reply)) != "answer:new" || !slices.Equal(got, []string{"old", "new"}) {
		t.Errorf("reply = %+v after b answered %v, want the answer to new after the stale answer to old", reply, got)
	}
}

// noOutputExecution completes its turn without ever calling OnMessage --
// standing in for an agent whose Execute() yields nothing at all, for
// TestRawExec_NoOutputErrors.
type noOutputExecution struct{}

func (noOutputExecution) ID() string { return "no-output" }

func (noOutputExecution) Queue(ctx context.Context, steps ...*proto.Step) error {
	return nil
}

func (noOutputExecution) Run(ctx context.Context, handler harness.Handler) error {
	return handler.OnComplete(ctx, "no-output")
}

func (noOutputExecution) Checkpoint(ctx context.Context) (harness.Checkpoint, error) { return harness.Checkpoint{}, nil }

func (noOutputExecution) Close(ctx context.Context) error { return nil }

type noOutputHarness struct{}

func (noOutputHarness) Start(ctx context.Context, conversationID string, config []byte, resume harness.ResumePoint) (harness.Execution, error) {
	return noOutputExecution{}, nil
}

// TestRawExec_NoOutputErrors confirms rawExec fails loudly when a turn
// completes successfully but produces no output text at all, instead of
// silently returning "" for its own caller (execA2A) to then fail on with a
// confusing "not an A2A message" error further downstream.
func TestRawExec_NoOutputErrors(t *testing.T) {
	c, _ := relaytest.NewController(t, map[string]harness.Harness{"a": noOutputHarness{}})
	ctx := context.Background()

	_, err := rawExec(ctx, c, &proto.CreateInteractionEvent{
		AgentId:        "a",
		ConversationId: "conv-1",
		Inputs:         []*proto.Step{InputStep("hi")},
	})
	if err == nil {
		t.Fatal("rawExec with an agent that produced no output: got nil error, want one")
	}
	if !strings.Contains(err.Error(), "no output") {
		t.Errorf("err = %q, want it to mention the agent producing no output", err)
	}
}

// TestRunRelayLoop_RecoversHopRecordedButNeverAttempted confirms a crash
// after a hop's target agent is decided but before that agent's own
// execA2A call ever ran doesn't leave the task stuck: "a" replies, handing
// off to "b", but "b"'s conversation is left untouched, and runRelayLoop
// must reconstruct and resend "a"'s reply to "b" rather than erroring.
func TestRunRelayLoop_RecoversHopRecordedButNeverAttempted(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: passesBack(func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "from-a:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	})}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "b", "a", "done:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "seed")
	s, err := newTestSession(ctx, el, "a", bootstrap)
	if err != nil {
		t.Fatalf("newTestSession: %v", err)
	}
	rb := backend{c: c, el: el, pub: &recordingPublisher{}, alive: alive}
	// Drive "a"'s turn directly (not via the full relay loop, which would
	// immediately go on to attempt "b" too) and record its result, leaving
	// "b" untouched -- the exact crash window this test targets.
	aActorID := ActorID(s.ID, "a")
	aReply, err := execA2A(ctx, c, el, "a", aActorID, s.ID, bootstrap)
	if err != nil {
		t.Fatalf("execA2A(a): %v", err)
	}
	if err := recordTaskStatus(ctx, rb, s, aReply); err != nil {
		t.Fatalf("recordTaskStatus: %v", err)
	}

	// Confirm the constructed state: "b" is next, but nothing is logged for
	// "b" yet.
	last, lastStep, _, err := lastHop(ctx, rb, s)
	if err != nil {
		t.Fatalf("s.lastHop: %v", err)
	}
	if last == nil || last.To != "b" {
		t.Fatalf("lastHop() = %+v, want an envelope with To \"b\"", last)
	}
	if lastStep.State == proto.State_STATE_PENDING {
		t.Fatalf("lastHop's own lastStep.State = %v, want not PENDING (b's own hop was never attempted)", lastStep.State)
	}

	res, err := Relayer{Controller: c, Log: el}.Run(ctx, s, s.Message, &recordingPublisher{}, alive)
	if err != nil {
		t.Fatalf("Run: %v, want it to recover by resending the never-attempted hop to b", err)
	}
	if got, want := relaytest.TextOf(relaytest.InMessage(res)), "done:from-a:seed"; got != want {
		t.Errorf("result text = %q, want %q", got, want)
	}
}

// TestDeleteActor_FallsBackToTheAgentsHarness confirms an actor whose revision's harness is gone is deleted through its agent's own harness.
func TestDeleteActor_FallsBackToTheAgentsHarness(t *testing.T) {
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{}}
	c, _ := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	deleteActor(context.Background(), c, "actor-1", "a@gonegonegone")
	if !slices.Equal(a.Deleted, []string{"actor-1"}) {
		t.Errorf("deleted %v, want the actor deleted through a's own harness", a.Deleted)
	}
}

func TestSessionActorID_DeterministicAndIsolatedPerInstance(t *testing.T) {
	if ActorID("inst1", "agent") != ActorID("inst1", "agent") {
		t.Error("sessionsessionActorID is not deterministic for the same (session, agent)")
	}
	if ActorID("inst1", "a") == ActorID("inst1", "b") {
		t.Error("sessionsessionActorID collided for two different agents under the same session")
	}
	if ActorID("inst1", "agent") == ActorID("inst2", "agent") {
		t.Error("sessionsessionActorID collided for the same agent under two different sessions")
	}
}

// TestSessionActorID_BoundedRegardlessOfInputLength confirms sessionsessionActorID's result
// never exceeds Kubernetes' 63-byte resource name limit.
func TestSessionActorID_BoundedRegardlessOfInputLength(t *testing.T) {
	actorID := ActorID(strings.Repeat("s", 200), strings.Repeat("a", 200))
	if len(actorID) > 63 {
		t.Errorf("ActorID(long session, long agent) = %q is %d bytes, want <= %d", actorID, len(actorID), 63)
	}
}

// TestSessionActorID_PrefixIsReadableAgentName confirms sessionActorID keeps agent's
// own first actorIDPrefixBytes bytes verbatim at the front of its result.
func TestSessionActorID_PrefixIsReadableAgentName(t *testing.T) {
	if got, want := ActorID("sess", "short"), "short-"; !strings.HasPrefix(got, want) {
		t.Errorf("ActorID(short agent) = %q, want prefix %q", got, want)
	}
	long := "a-very-long-agent-name-that-exceeds-ten-bytes"
	if got, want := ActorID("sess", long), long[:actorIDPrefixBytes]+"-"; !strings.HasPrefix(got, want) {
		t.Errorf("ActorID(long agent) = %q, want prefix %q", got, want)
	}
}

// TestSessionActorID_KagentAgentID confirms a namespace/name agent ID still makes a valid actor name.
func TestSessionActorID_KagentAgentID(t *testing.T) {
	name := ActorID("sess", "ns/chat-agent")
	if !regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`).MatchString(name) {
		t.Errorf("sessionsessionActorID = %q, want a DNS label", name)
	}
	if !strings.HasPrefix(name, "ns-chat-ag-") {
		t.Errorf("sessionsessionActorID = %q, want the agent ID's readable prefix", name)
	}
}

// newTestSession returns a session of agent whose first message is bootstrap, which its caller admitted, as the session package hands one to Run.
func newTestSession(ctx context.Context, el eventlog.EventLog, agent string, bootstrap *hop.Envelope) (Session, error) {
	bootstrap.TaskID = a2a.NewTaskID()
	if bootstrap.StepID == "" {
		bootstrap.StepID = uuid.NewString()
	}
	return Session{ID: a2a.NewContextID(), TaskID: string(bootstrap.TaskID), Agent: agent, Message: bootstrap}, nil
}

// testRelay runs a new session of agent whose first message carries bootstrapData to its end, and returns the final reply's text and the session.
func testRelay(ctx context.Context, t *testing.T, c *controller.Controller, el eventlog.EventLog, agent, bootstrapData string) (string, Session, error) {
	t.Helper()
	s, err := newTestSession(ctx, el, agent, relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, agent, bootstrapData))
	if err != nil {
		return "", s, err
	}
	res, err := Relayer{Controller: c, Log: el}.Run(ctx, s, s.Message, &recordingPublisher{}, alive)
	if err != nil {
		return "", s, err
	}
	return relaytest.TextOf(relaytest.InMessage(res)), s, nil
}

// alive is the alive check of a session nothing cancels or tears down.
func alive(context.Context) error { return nil }

// recordingPublisher records every status the relay published.
type recordingPublisher struct {
	mu        sync.Mutex
	published []a2a.TaskState
}

func (p *recordingPublisher) Publish(_ context.Context, _, _ string, _ *a2a.Message, update *a2a.TaskStatusUpdateEvent, _ []*a2a.Artifact) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.published = append(p.published, update.Status.State)
	return nil
}

// forEachFunc calls f with every function of the package's non-test files.
func forEachFunc(t *testing.T, f func(fset *token.FileSet, file string, fn *ast.FuncDecl)) {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				f(fset, name, fn)
			}
		}
	}
}

// TestAlive_OnlyInRelayLoops confirms the caller's alive check is called only by the relay loops, before every hop and once after the last, so a cancellation or a teardown is served at the same points on every path.
func TestAlive_OnlyInRelayLoops(t *testing.T) {
	allowed := map[string]bool{"relayToReply": true, "runCanceledTask": true}
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		if allowed[fn.Name.Name] {
			return
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "alive" {
					t.Errorf("%s: %s calls the alive check, which only the relay loops may, so every check happens at the same points", fset.Position(call.Pos()), fn.Name.Name)
				}
			}
			return true
		})
	})
}

// TestDeliverable_IsTheOnlyDelivery confirms the caller's admitted message becomes a hop only through deliverable, and the session's message is read only to stand for the task's input before any was delivered.
// So the relay delivers only the message its caller admitted and passed to Run.
func TestDeliverable_IsTheOnlyDelivery(t *testing.T) {
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.CallExpr:
				if id, ok := n.Fun.(*ast.Ident); ok && id.Name == "deliverable" && fn.Name.Name != "relay" {
					t.Errorf("%s: %s delivers a client's message, which only relay may, through deliverable", fset.Position(n.Pos()), fn.Name.Name)
				}
			case *ast.SelectorExpr:
				if id, ok := n.X.(*ast.Ident); ok && id.Name == "s" && n.Sel.Name == "Message" && fn.Name.Name != "deriveStatus" {
					t.Errorf("%s: %s reads the session's message, which only deriveStatus may, so only the message the caller admitted is delivered", fset.Position(n.Pos()), fn.Name.Name)
				}
			}
			return true
		})
	})
}

// TestHarnessOf_PinsOnlyTheFirstAgent confirms a session's pinned harness runs only its first agent, and every callee runs on its own.
func TestHarnessOf_PinsOnlyTheFirstAgent(t *testing.T) {
	s := Session{ID: "ctx-1", Agent: "a", Harness: "a@abcdefabcdef"}
	if got := harnessOf(s, "a"); got != "a@abcdefabcdef" {
		t.Errorf("the first agent runs on %q, want the pinned revision", got)
	}
	if got := harnessOf(s, "b"); got != "b" {
		t.Errorf("a callee runs on %q, want its own harness", got)
	}
}

// TestRun_DeliversFollowUpOnce confirms a follow-up the caller admitted goes to the agent whose reply paused the session, and that passing it again, as a holder resumed after a crash does, never delivers it twice.
func TestRun_DeliversFollowUpOnce(t *testing.T) {
	var got []string
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		got = append(got, relaytest.TextOf(relaytest.InMessage(in)))
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "more?"), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "first"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil {
		t.Fatal(err)
	}
	followUp := &hop.Envelope{From: CheckpointdIdentity, To: "a", StepID: uuid.NewString(), TaskID: a2a.TaskID(s.TaskID), Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("second")), Type: hop.DataTypeMessage}}
	s.Message = followUp
	for range 2 {
		if _, err := r.Run(ctx, s, followUp, &recordingPublisher{}, alive); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []string{"first", "second"}) {
		t.Errorf("a got %v, want the first message and the follow-up once each", got)
	}
}

// passesBack makes respond the first agent of a call chain, which answers the client with b's answer once b answered it, and with respond's reply to any other input.
// Its answer is a task-shaped reply of the task checkpointd assigned, since a2a allows a plain message only before a task exists.
func passesBack(respond func(in *hop.Envelope) (*hop.Envelope, error)) func(in *hop.Envelope) (*hop.Envelope, error) {
	var assigned a2a.TaskID
	return func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == CheckpointdIdentity {
			assigned = in.TaskID
		}
		if in.From != "b" {
			return respond(in)
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, relaytest.TextOf(relaytest.InMessage(in)))
		reply.Data.Task.ID = assigned
		return reply, nil
	}
}

// TestRun_FailsTaskOnInvalidAnswer confirms an answer a2a doesn't allow ends the task failed at once, as a2a-go fails it, since asking the agent again can't fix it.
func TestRun_FailsTaskOnInvalidAnswer(t *testing.T) {
	for _, tc := range []struct {
		name string
		// answer is agent a's reply to the client's first message, or to b's answer when b is called.
		answer func(in *hop.Envelope) *hop.Envelope
		// b answers a's call, when a calls it.
		b func(in *hop.Envelope) *hop.Envelope
	}{
		{"a reply naming another task", func(in *hop.Envelope) *hop.Envelope {
			reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done")
			reply.Data.Task.ID = "another-task"
			return reply
		}, nil},
		{"an agent other than the first answering the client", func(in *hop.Envelope) *hop.Envelope {
			return relaytest.EnvNew(a2a.MessageRoleUser, "a", "b", "help")
		}, func(in *hop.Envelope) *hop.Envelope {
			return relaytest.ReplyFrom(in, "b", "", "the answer")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turns := 0
			a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				turns++
				return tc.answer(in), nil
			}}
			b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				return tc.b(in), nil
			}}
			c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
			ctx := context.Background()
			r := Relayer{Controller: c, Log: el}
			s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				// A resumed relay loop finds the task ended, so the agent is never asked again.
				if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil || res != nil {
					t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
				}
			}
			if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
				t.Errorf("task = %s, %v, want failed", status.State(), err)
			}
			if turns != 1 {
				t.Errorf("a ran %d turns, want 1, since an invalid answer is never delivered again", turns)
			}
		})
	}
}

// TestRun_FailsTaskAnsweredWithMessageAfterTask confirms a plain message answering a task the agent already replied with fails the task, since a2a allows a plain message only before a task exists.
func TestRun_FailsTaskAnsweredWithMessageAfterTask(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if relaytest.TextOf(relaytest.InMessage(in)) == "first" {
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "more?"), nil
		}
		return relaytest.ReplyFrom(in, "a", "", "just text"), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "first"))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil || res == nil || res.Data.Type != hop.DataTypeTask {
		t.Fatalf("Run = %+v, %v, want the task-shaped reply", res, err)
	}
	followUp := &hop.Envelope{From: CheckpointdIdentity, To: "a", StepID: uuid.NewString(), TaskID: a2a.TaskID(s.TaskID), Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("second")), Type: hop.DataTypeMessage}}
	s.Message = followUp
	if res, err := r.Run(ctx, s, followUp, &recordingPublisher{}, alive); err != nil || res != nil {
		t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
		t.Errorf("task = %s, %v, want failed", status.State(), err)
	}
}

// TestRun_FailsTaskWithNoOutput confirms a turn that completes without any output fails the task instead of being run again.
func TestRun_FailsTaskWithNoOutput(t *testing.T) {
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": noOutputHarness{}})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil || res != nil {
		t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
		t.Errorf("task = %s, %v, want failed", status.State(), err)
	}
}

// TestRun_ReturnsNoReplyWithoutAnAgentsAnswer confirms Run returns no reply when no agent's answer ended the relay loop, such as a canceled message that was never delivered or a teardown.
func TestRun_ReturnsNoReplyWithoutAnAgentsAnswer(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Error("a ran, though the message is never delivered")
		return relaytest.ReplyFrom(in, "a", "", "hi"), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	for _, stop := range []error{ErrTaskCanceled, errors.New("the session stopped")} {
		s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
		if err != nil {
			t.Fatal(err)
		}
		res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, func(context.Context) error { return stop })
		if res != nil || (err != nil && !errors.Is(err, stop)) {
			t.Errorf("Run with %v = %+v, %v, want no reply, since no agent answered", stop, res, err)
		}
	}
}

// TestDeliverable_DeliversTheCallersMessage confirms the relay delivers the message its caller admitted and addressed exactly as given, and only decides from its log whether it is still to be delivered.
func TestDeliverable_DeliversTheCallersMessage(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "more?"), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "first"))
	if err != nil {
		t.Fatal(err)
	}
	b := backend{c: c, el: el, pub: &recordingPublisher{}, alive: alive}
	if got, err := deliverable(ctx, b, s, s.Message); err != nil || got != s.Message {
		t.Fatalf("deliverable = %+v, %v, want the caller's message itself", got, err)
	}
	if _, err := (Relayer{Controller: c, Log: el}).Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil {
		t.Fatal(err)
	}
	if got, err := deliverable(ctx, b, s, s.Message); err != nil || got != nil {
		t.Errorf("deliverable after the agent took the message = %+v, %v, want nothing to deliver", got, err)
	}
}

// TestInvalidAnswer_MapsTheHarnessMark confirms a turn error the harness marked as an answer a2a doesn't allow becomes a2a.ErrInvalidAgentResponse, so the task fails instead of the turn being retried.
func TestInvalidAnswer_MapsTheHarnessMark(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "agent yielded a Message after already claiming a Task").WithDetails(&errdetails.ErrorInfo{Reason: hop.InvalidAgentResponseReason, Domain: "checkpointd"})
	if err != nil {
		t.Fatal(err)
	}
	// The controller wraps the harness's stream error twice before rawExec sees it.
	marked := fmt.Errorf("harness execution failed: %w", fmt.Errorf("gRPC harness streaming failure: %w", st.Err()))
	if err := invalidAnswer(marked); !errors.Is(err, a2a.ErrInvalidAgentResponse) {
		t.Errorf("invalidAnswer of the harness's mark = %v, want it an invalid answer", err)
	}
	unmarked := fmt.Errorf("harness execution failed: %w", status.Error(codes.Unavailable, "connection refused"))
	if err := invalidAnswer(unmarked); errors.Is(err, a2a.ErrInvalidAgentResponse) {
		t.Errorf("invalidAnswer of an unmarked failure = %v, want it left retryable", err)
	}
}

// TestRun_FailsTaskTheHarnessRejected confirms a turn the harness rejected as an answer a2a doesn't allow fails the task at once instead of being retried.
func TestRun_FailsTaskTheHarnessRejected(t *testing.T) {
	var turns atomic.Int32
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		turns.Add(1)
		st, err := status.New(codes.FailedPrecondition, "agent yielded a Message after already claiming a Task").WithDetails(&errdetails.ErrorInfo{Reason: hop.InvalidAgentResponseReason, Domain: "checkpointd"})
		if err != nil {
			return nil, err
		}
		return nil, st.Err()
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil || res != nil {
		t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
		t.Errorf("task = %s, %v, want failed", status.State(), err)
	}
	if n := turns.Load(); n != 1 {
		t.Errorf("the harness ran %d turns, want the rejected one only", n)
	}
}

// otherTaskAgent is a first agent that reports progress to itself and then reports a task checkpointd never assigned, and it counts the cancel turns it gets.
func otherTaskAgent(cancels *atomic.Int32) *relaytest.FakeHarness {
	return &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		switch {
		case in.Cancel:
			cancels.Add(1)
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, ""), nil
		case in.From == CheckpointdIdentity:
			return relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "thinking"), nil
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done")
		reply.Data.Task.ID = "someone-elses-task"
		return reply, nil
	}}
}

// TestRun_CancelAfterInvalidAnswerFailsTask confirms a cancellation requested after an answer a2a doesn't allow was logged, and before the relay loop judged it, still fails the task, as it ends without the cancellation.
func TestRun_CancelAfterInvalidAnswerFailsTask(t *testing.T) {
	var cancels atomic.Int32
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": otherTaskAgent(&cancels)})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	checks := 0
	alive := func(context.Context) error {
		checks++
		// The third check is the first after the invalid answer, which the cancellation reaches first.
		if checks >= 3 {
			return ErrTaskCanceled
		}
		return nil
	}
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil || res != nil {
		t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
		t.Errorf("task = %s, %v, want failed, since its answer is one a2a doesn't allow", status.State(), err)
	}
	if n := cancels.Load(); n != 0 {
		t.Errorf("a got %d cancel turns, want none, since the task failed first", n)
	}
}

// TestRun_ResumedInvalidAnswerFailsCanceledTask confirms a relay loop resumed from a logged answer a2a doesn't allow fails the task, though a cancellation is pending, and runs no turn.
func TestRun_ResumedInvalidAnswerFailsCanceledTask(t *testing.T) {
	var cancels atomic.Int32
	a := otherTaskAgent(&cancels)
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	// A crash came after the first agent's invalid answer was logged and before any relay loop judged it.
	invalid := relaytest.TaskReply(s.Message, "a", "", a2a.TaskStateCompleted, "done")
	invalid.Data.Task.ID = "someone-elses-task"
	actor := ActorID(s.ID, "a")
	for _, ev := range []*proto.StepEvent{
		{ConversationId: actor, AgentId: "a", SessionId: s.ID, Steps: []*proto.Step{InputStep(relaytest.MustJSON(t, s.Message))}, State: proto.State_STATE_PENDING},
		{ConversationId: actor, SessionId: s.ID, Steps: []*proto.Step{relaytest.TextStep(relaytest.MustJSON(t, invalid))}, State: proto.State_STATE_PENDING},
		{ConversationId: actor, SessionId: s.ID, State: proto.State_STATE_COMPLETED},
	} {
		if _, err := el.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	canceled := func(context.Context) error { return ErrTaskCanceled }
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, canceled); err != nil || res != nil {
		t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
		t.Errorf("task = %s, %v, want failed, since its answer is one a2a doesn't allow", status.State(), err)
	}
	if n := len(a.Starts); n != 0 || cancels.Load() != 0 {
		t.Errorf("a ran %d turns and got %d cancel turns, want none", n, cancels.Load())
	}
}

// TestRun_FailsTaskAnsweredWithNoData confirms a first agent whose turn yielded neither a message nor a task fails its task, as a2a-go's server fails an execution that produced no events.
func TestRun_FailsTaskAnsweredWithNoData(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		// The real harness answers so when the agent yielded nothing.
		return &hop.Envelope{From: "a", Reply: true}, nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); err != nil || res != nil {
		t.Fatalf("Run = %+v, %v, want no reply, since the answer is the failed task", res, err)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State() != a2a.TaskStateFailed {
		t.Errorf("task = %s, %v, want failed", status.State(), err)
	}
}

// TestRun_ResumedEndedTaskRunsNothing confirms a relay loop resumed after checkpointd ended its task runs no turn and returns no reply, while the session reads as paused at its first agent.
func TestRun_ResumedEndedTaskRunsNothing(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == CheckpointdIdentity {
			// The agent calls b, which a crash then left pending when checkpointd ended the task.
			return &hop.Envelope{From: "a", To: "b", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
		}
		t.Error("a ran after its task ended")
		return relaytest.ReplyFrom(in, "a", "", "late"), nil
	}}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "b", "a", "helped"), nil
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	// The first turn runs, and the caller's stop leaves a's call to b pending.
	stop := errors.New("the session stopped")
	checks := 0
	stopAfterFirst := func(context.Context) error {
		checks++
		if checks > 1 {
			return stop
		}
		return nil
	}
	if _, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, stopAfterFirst); !errors.Is(err, stop) {
		t.Fatalf("Run = %v, want the caller's stop", err)
	}
	if err := r.AppendRecord(ctx, s, Record{TaskEnded: a2a.TaskID(s.TaskID), State: a2a.TaskStateFailed}); err != nil {
		t.Fatal(err)
	}
	if res, err := r.Run(ctx, s, nil, &recordingPublisher{}, alive); err != nil || res != nil {
		t.Errorf("Run after the end = %+v, %v, want no reply and no turn", res, err)
	}
	if n := b.StartedFor(ActorID(s.ID, "b")); n != 0 {
		t.Errorf("b ran %d turns, want none, since the task ended before its call was delivered", n)
	}
	if agent, err := r.PausedAgent(ctx, s); err != nil || agent != "a" {
		t.Errorf("PausedAgent = %q, %v, want the first agent, since its task ended", agent, err)
	}
}

// TestRun_ReturnsLostActorWithoutWriting confirms a turn whose actor is lost for good is tried once, and Run returns the loss to its caller without ending the task itself, since the caller ends the task and the session.
func TestRun_ReturnsLostActorWithoutWriting(t *testing.T) {
	var turns atomic.Int32
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		turns.Add(1)
		return nil, fmt.Errorf("resuming a's actor: %w", harness.ErrActorLost)
	}}
	c, el := relaytest.NewController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	r := Relayer{Controller: c, Log: el}
	s, err := newTestSession(ctx, el, "a", relaytest.EnvNew(a2a.MessageRoleUser, CheckpointdIdentity, "a", "go"))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := r.Run(ctx, s, s.Message, &recordingPublisher{}, alive); !errors.Is(err, harness.ErrActorLost) || res != nil {
		t.Fatalf("Run = %+v, %v, want the lost actor's error", res, err)
	}
	if n := turns.Load(); n != 1 {
		t.Errorf("the turn ran %d times, want once, since a lost actor never runs again", n)
	}
	if status, _, err := r.TaskStatus(ctx, s, a2a.TaskID(s.TaskID)); err != nil || status.State().Terminal() {
		t.Errorf("task = %s, %v, want no end from the relay, which leaves it to the caller", status.State(), err)
	}
}
