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
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/google/uuid"
	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/proto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

// Session is the static part of a session its caller holds, which changes only under the caller's claim.
// The relay assumes the caller holds the session and that no other goroutine in the cluster runs it.
type Session struct {
	// ID is the session's ID, which is its context ID.
	ID string
	// TaskID is the session's current task.
	TaskID string
	// Agent is the session's first agent.
	Agent string
	// Harness is the harness that runs the first agent's actor, or empty for the agent's own.
	Harness string
	// Message is the current task's newest client message, which is its first message until a follow-up is recorded.
	Message *hop.Envelope
}

// Publisher publishes a task's status to the task store, which the relay does only best-effort.
type Publisher interface {
	Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error
}

// Relayer runs sessions' turns on Controller and logs them to Log.
type Relayer struct {
	Controller *controller.Controller
	Log        eventlog.EventLog
}

// backend is what the relay's functions run with: the controller, the event log, and for a relay loop the publisher and the caller's alive check.
type backend struct {
	c     *controller.Controller
	el    eventlog.EventLog
	pub   Publisher
	alive func(context.Context) error
}

// backend returns the backend of r's functions that run no relay loop.
func (r Relayer) backend() backend {
	return backend{c: r.Controller, el: r.Log}
}

// Run delivers msg, the client's message the caller admitted, unless the log shows its agent already took it, and then runs the relay loop to its stop.
// msg is nil when the caller has no message to deliver, and the loop resumes from where the log left off.
// alive is called before every hop and once after the last: nil lets the loop go on, ErrTaskCanceled starts or continues the task's compensation, and any other error stops the loop and is returned unchanged.
// A status between stopping points is published to pub best-effort, and the caller publishes every stopping status.
//
// The caller answers its client from what Run returns, so the result must be one a2a allows:
// the first agent's plain message only when it ends an exchange that never had a task, the first agent's task-shaped reply, or nil when the answer is the task the store holds.
// Run never returns another agent's reply, a client's message, or a hop it made itself, and it ends the task failed on an answer a2a doesn't allow instead of returning it.
// An actor the task needs that is gone for good returns an error wrapping harness.ErrActorLost, and Run writes nothing for it, since the caller ends the task and the session.
func (r Relayer) Run(ctx context.Context, s Session, msg *hop.Envelope, pub Publisher, alive func(context.Context) error) (*hop.Envelope, error) {
	b := r.backend()
	b.pub, b.alive = pub, alive
	res, err := relay(ctx, b, s, msg)
	if errors.Is(err, a2a.ErrInvalidAgentResponse) {
		// a2a fails a task on an answer it doesn't allow, and retrying can't fix it, so the task ends failed and the answer is the task.
		utils.Infof("session %s: task %s fails: %v", s.ID, s.TaskID, err)
		return nil, endTask(ctx, b, s, a2a.TaskStateFailed)
	}
	if err != nil {
		// A stopped loop leaves no reply to answer with, and a lost actor's error is the caller's to act on, since only it ends a session.
		return nil, err
	}
	// The loop returns only a judged reply of the first agent to the caller, which is a message or a task, or nil.
	return res, nil
}

// DeleteActors deletes every private actor the session created, now that the session ended and none of them will ever be revisited.
func (r Relayer) DeleteActors(ctx context.Context, s Session) error {
	if !cleanupActors(ctx, r.backend(), s) {
		return fmt.Errorf("session %s: deleting its actors failed", s.ID)
	}
	return nil
}

// PausedAgent returns the agent whose reply paused the session for its caller's next message.
func (r Relayer) PausedAgent(ctx context.Context, s Session) (string, error) {
	return pausedAgent(ctx, r.backend(), s)
}

// AppendRecord durably appends rec to the session's log, which only the relay itself and tests that simulate its crashes do.
func (r Relayer) AppendRecord(ctx context.Context, s Session, rec Record) error {
	return appendRecord(ctx, r.backend(), s, rec)
}

// TaskStatus returns the status of the session's task taskID as its log records it, and the log's last step.
// The caller applies on top any end of the task that only its own tables record.
// The step is read before the events, so an event appended meanwhile is never counted as part of the status.
func (r Relayer) TaskStatus(ctx context.Context, s Session, taskID a2a.TaskID) (Status, int64, error) {
	step, err := r.Log.LastSessionStep(ctx, s.ID)
	if err != nil {
		return Status{}, 0, fmt.Errorf("reading the last step of session %s: %w", s.ID, err)
	}
	events, err := r.Log.EventsBySessionID(ctx, s.ID)
	if err != nil {
		return Status{}, 0, fmt.Errorf("loading history for session %s: %w", s.ID, err)
	}
	return deriveStatus(events, taskID, s), step, nil
}

// taskStatus returns the status of the session's current task as its log records it while the session runs.
func (b backend) taskStatus(ctx context.Context, s Session) (Status, error) {
	events, err := b.el.EventsBySessionID(ctx, s.ID)
	if err != nil {
		return Status{}, fmt.Errorf("loading history for session %s: %w", s.ID, err)
	}
	return deriveStatus(events, a2a.TaskID(s.TaskID), s), nil
}

// CheckpointdIdentity is the reserved hop.From/hop.To value standing in for
// checkpointd itself, stamped as a task's bootstrap message's From and a
// continuation's own From.
const CheckpointdIdentity = ""

// IsTerminalReply reports whether res carries no further recipient.
func IsTerminalReply(res *hop.Envelope) bool {
	return res.To == CheckpointdIdentity
}

// NewestText returns the text of the last non-empty Content_Text step in
// steps.
func NewestText(steps []*proto.Step) string {
	var text string
	for _, step := range steps {
		content := step.GetContent()
		if content == nil {
			continue
		}
		for _, c := range content.Content {
			if t := c.GetText().GetText(); t != "" {
				text = t
			}
		}
	}
	return text
}

// visitedActorsFromHistory returns the private actor ID and agent of every actor the session may have created, for cleanupActors to delete.
func visitedActorsFromHistory(ctx context.Context, b backend, s Session) (map[string]string, error) {
	events, err := b.el.EventsBySessionID(ctx, s.ID)
	if err != nil {
		return nil, fmt.Errorf("loading history for session %s: %w", s.ID, err)
	}
	actors := make(map[string]string)
	// Controller.Exec creates an actor before logging its first input, so an actor canceled in between is only known from who it was addressed by.
	if s.Agent != "" {
		actors[ActorID(s.ID, s.Agent)] = s.Agent
	}
	for _, ev := range events {
		if ev.AgentId != "" && ev.ConversationId != "" {
			actors[ev.ConversationId] = ev.AgentId
		}
		if env, ok := hop.Parse(NewestText(ev.Steps)); ok && env.To != "" && !IsTerminalReply(env) {
			actors[ActorID(s.ID, env.To)] = env.To
		}
	}
	return actors, nil
}

// IsInput reports whether ev logged an input delivered to an
// actor (wrapped Role: "user" by InputStep/historySteps) as opposed to
// that actor's own reply (wrapped Role: "assistant").
func IsInput(ev *proto.StepEvent) bool {
	for _, s := range ev.Steps {
		if c := s.GetContent(); c != nil && c.Role == "user" {
			return true
		}
	}
	return false
}

// IsRecord reports whether ev is one of checkpointd's own records written with recordStep.
func IsRecord(ev *proto.StepEvent) bool {
	for _, s := range ev.Steps {
		if c := s.GetContent(); c != nil && c.Role == recordRole {
			return true
		}
	}
	return false
}

// recordRole is the step role of checkpointd's own records, which is neither "user" nor "assistant".
const recordRole = "checkpointd"

// recordStep wraps data as a step of checkpointd's own durable record, whose role is neither "user" nor "assistant".
func recordStep(data string) *proto.Step {
	return &proto.Step{
		Type: &proto.Step_Content{
			Content: &proto.ContentStep{
				Role: recordRole,
				Content: []*proto.Content{{
					Type: &proto.Content_Text{Text: &proto.TextContent{Text: data}},
				}},
			},
		},
	}
}

// Record is one of checkpointd's own records of how a relay loop ran a task that did not end on its own.
type Record struct {
	// Compensating is the canceled task whose pending call the relay loop answered with the cancellation, so its later turns are the task's compensation.
	Compensating a2a.TaskID `json:"compensating,omitempty"`
	// TaskEnded is the task the relay loop ended, so the session waits for its first agent's next message.
	TaskEnded a2a.TaskID `json:"task_ended,omitempty"`
	// State is the state TaskEnded ended its task with.
	State a2a.TaskState `json:"state,omitempty"`
}

// parseRecord returns the relay record ev holds, if it holds one.
func parseRecord(ev *proto.StepEvent) (Record, bool) {
	var r Record
	if !IsRecord(ev) {
		return r, false
	}
	if err := json.Unmarshal([]byte(stepText(ev.Steps)), &r); err != nil {
		return r, false
	}
	return r, r.Compensating != "" || r.TaskEnded != ""
}

// appendRecord durably appends r to the session's log.
func appendRecord(ctx context.Context, b backend, s Session, r Record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("encoding relay record: %w", err)
	}
	_, err = b.el.Append(ctx, &proto.StepEvent{
		ConversationId: ActorID(s.ID, s.Agent),
		SessionId:      s.ID,
		Steps:          []*proto.Step{recordStep(string(data))},
	})
	return err
}

// stepText returns the text of the first non-empty Content_Text found
// across steps, or "" if there is none.
func stepText(steps []*proto.Step) string {
	for _, step := range steps {
		content := step.GetContent()
		if content == nil {
			continue
		}
		for _, c := range content.Content {
			if text := c.GetText().GetText(); text != "" {
				return text
			}
		}
	}
	return ""
}

// runRelayLoop resumes the session's relay loop from the hop the event log last holds, which is what a restart does.
// A client's message no agent took yet is deliverable's to deliver, so a session that logged no hop has nothing to resume.
func runRelayLoop(ctx context.Context, b backend, s Session) (res *hop.Envelope, err error) {
	res, err = establishRelayState(ctx, b, s)
	if err != nil || res == nil {
		return nil, err
	}
	// driveRelayLoop runs the caller's check before relaying res, so a cancellation or a stop is served there.
	return driveRelayLoop(ctx, b, s, res)
}

// pausedAgent returns the agent whose reply paused the session for its external caller's next message.
func pausedAgent(ctx context.Context, b backend, s Session) (string, error) {
	last, _, taskEnded, err := lastHop(ctx, b, s)
	if err != nil {
		return "", err
	}
	if taskEnded {
		// A session whose task checkpointd ended waits for its first agent's next message, as if the first agent had answered.
		return s.Agent, nil
	}
	if last == nil {
		return "", fmt.Errorf("no hop recorded yet for this session, so there is nothing to continue")
	}
	if !IsTerminalReply(last) {
		return "", fmt.Errorf("last hop is still addressed to %q, not paused for external continuation", last.To)
	}
	return last.From, nil
}

// establishRelayState returns what driveRelayLoop should resume from.
func establishRelayState(ctx context.Context, b backend, s Session) (*hop.Envelope, error) {
	last, lastStep, taskEnded, err := lastHop(ctx, b, s)
	if err != nil {
		return nil, err
	}
	if taskEnded || last == nil {
		// A task checkpointd ended leaves nothing to resume, and neither does an empty log.
		return nil, nil
	}
	if lastStep.State == proto.State_STATE_COMPLETED {
		return last, nil
	}
	out, err := completePendingTurn(ctx, b, s, lastStep)
	if err != nil {
		return nil, err
	}
	res, valid := hop.Parse(out)
	if !valid {
		return nil, fmt.Errorf("resumed reply for actor %s is not an A2A message: %s: %w", lastStep.ConversationId, out, a2a.ErrInvalidAgentResponse)
	}
	// The relay loop judges and publishes res before it acts on it.
	return res, nil
}

// completePendingTurn completes the turn lastStep started but never committed, as a resumed relay loop does after a crash.
func completePendingTurn(ctx context.Context, b backend, s Session, lastStep *proto.StepEvent) (string, error) {
	utils.Debugf("completing still-pending turn for actor %s", lastStep.ConversationId)
	// SessionId must be set here exactly like execA2A sets it, since
	// Controller.Exec passes it into newLogger, which stamps every event
	// this retry commits with this session.
	return retryExec(ctx, b.c, &proto.CreateInteractionEvent{
		ConversationId: lastStep.ConversationId,
		SessionId:      s.ID,
	})
}

// driveRelayLoop is the shared tail of runRelayLoop and of relay's delivery of a hop deliverable returned:
// given res, the current hop's reply, keep relaying to whoever its
// hop.To until one carries no further recipient.
//
// Every hop's target agent gets its own private actor in the session, which
// lives until the session ends.
func driveRelayLoop(ctx context.Context, b backend, s Session, res *hop.Envelope) (*hop.Envelope, error) {
	res, err := relayToReply(ctx, b, s, res)
	if errors.Is(err, ErrTaskCanceled) {
		res, err = runCanceledTask(ctx, b, s, res)
	}
	if err != nil {
		return nil, err
	}

	// The session stays for the context's next task, whose first message its first agent gets as a new turn.
	return res, nil
}

// relayToReply relays res to whoever its hop.To names, and each reply onward, until a reply carries no further recipient.
// It returns alive's error together with the reply that met it, and an error wrapping a2a.ErrInvalidAgentResponse for an answer a2a doesn't allow.
func relayToReply(ctx context.Context, b backend, s Session, res *hop.Envelope) (*hop.Envelope, error) {
	for {
		// Every reply is judged before anything acts on it, a cancellation's compensation included, and so is the one a resumed relay loop starts from.
		if err := b.judge(ctx, s, res); err != nil {
			return nil, err
		}
		// Only a judged reply is published, so the store never sees an answer a2a doesn't allow.
		if err := recordTaskStatus(ctx, b, s, res); err != nil {
			return res, err
		}
		// The caller's check runs before every hop and once after the last, which is the only check of a relay loop, so a cancellation or any other stop recorded at any time takes effect.
		if err := b.alive(ctx); err != nil {
			return res, err
		}
		if IsTerminalReply(res) {
			return res, nil
		}
		agent := res.To
		utils.Debugf("relaying %s -> %s", res.From, agent)
		// res is forwarded as-is; execA2A mints a fresh StepID if this one
		// would collide with the target actor's own history.
		next, err := execA2A(ctx, b.c, b.el, harnessOf(s, agent), ActorID(s.ID, agent), s.ID, res)
		if err != nil {
			return nil, err
		}
		res = next
	}
}

// deleteActor deletes agent's actor actorID, retrying until it succeeds or ctx is done.
// Substrate fails to delete an actor that is still starting, so a deletion that fails is retried once the actor has settled.
func deleteActor(ctx context.Context, c *controller.Controller, actorID, agent string) {
	h, err := c.Registry().Harness(agent)
	if base, _, revised := strings.Cut(agent, "@"); err != nil && revised {
		// A revision whose harness is gone still names the agent, whose own harness deletes the actor as well.
		h, err = c.Registry().Harness(base)
	}
	if err != nil {
		utils.Infof("cleanup: could not look up harness %s, so actor %s is left behind: %v", agent, actorID, err)
		return
	}
	deleter, ok := h.(actorDeleter)
	if !ok {
		return
	}
	var b utils.Backoff
	for {
		err := deleter.DeleteActor(ctx, actorID)
		if err == nil {
			return
		}
		delay := b.Next(err)
		utils.Infof("deleting actor %s (%s) failed, retrying in %s: %v", actorID, agent, delay, err)
		if err := sleep(ctx, delay); err != nil {
			utils.Infof("cleanup: actor %s (%s) is left behind: %v", actorID, agent, err)
			return
		}
	}
}

// actorDeleter is implemented by harnesses backed by a deletable resource
// (substrate.SubstrateHarness's Substrate actor).
type actorDeleter interface {
	DeleteActor(ctx context.Context, actorID string) error
}

// cleanupActors deletes every private actor the session created, now that the session ended and none of them will ever be revisited.
func cleanupActors(ctx context.Context, b backend, s Session) bool {
	actors, err := visitedActorsFromHistory(ctx, b, s)
	if err != nil {
		utils.Infof("cleanup: could not derive visited actors for session %s: %v", s.ID, err)
		return false
	}
	for actorID, agent := range actors {
		utils.Infof("cleanup: deleting actor %s (%s)", actorID, agent)
		deleteActor(ctx, b.c, actorID, agent)
	}
	return true
}

// execA2A JSON-encodes msg, sends it to agent's private actor alongside that
// actor's prior history, retrying indefinitely on failure, and parses the reply as
// an A2A message.
func execA2A(ctx context.Context, c *controller.Controller, el eventlog.EventLog, agent, actorID, sessionID string, msg *hop.Envelope) (*hop.Envelope, error) {
	for {
		events, err := el.Events(ctx, actorID)
		if err != nil {
			return nil, fmt.Errorf("loading history for %s: %w", agent, err)
		}
		history := historySteps(events)
		// A caller may hand this a fresh envelope with no StepID at all (empty
		// is not a valid one on the wire -- harness/runtime.go's Connect rejects
		// it outright): mint unconditionally in that case. Only re-mint an
		// already-set one on an actual collision with this actor's own history.
		const maxStepIDAttempts = 5
		for attempt := 0; msg.StepID == "" || stepIDInUse(events, msg.StepID); attempt++ {
			if attempt >= maxStepIDAttempts {
				return nil, fmt.Errorf("could not mint a unique StepID for %s after %d attempts", agent, maxStepIDAttempts)
			}
			msg.StepID = uuid.NewString()
		}

		b, err := json.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("encoding message to %s: %v: %w", agent, err, a2a.ErrInvalidAgentResponse)
		}
		out, err := retryExec(ctx, c, &proto.CreateInteractionEvent{
			AgentId:        agent,
			ConversationId: actorID,
			Inputs:         append(history, InputStep(string(b))),
			SessionId:      sessionID,
		})
		if err != nil {
			return nil, err
		}
		reply, ok := hop.Parse(out)
		if !ok {
			return nil, fmt.Errorf("reply from %s is not an A2A message: %s: %w", agent, out, a2a.ErrInvalidAgentResponse)
		}
		// harness/runtime.go's Connect stamps every reply for a turn with exactly
		// the StepID that turn was delivered under.
		if reply.StepID == msg.StepID {
			return reply, nil
		}
		// The actor answered a turn it never finished earlier, so this stale reply is ignored and msg is delivered again.
		utils.Infof("agent %s answered StepID %q instead of %q, so the stale reply is ignored", agent, reply.StepID, msg.StepID)
	}
}

// historySteps returns events re-wrapped as one user step per turn, each carrying
// that turn's own logged A2A message JSON verbatim. A real a2asrv.AgentExecutor
// reconstruct ExecutorContext.StoredTask from them.
func historySteps(events []*proto.StepEvent) []*proto.Step {
	var steps []*proto.Step
	for _, ev := range events {
		if IsRecord(ev) {
			// checkpointd's own records were never part of the agent's conversation.
			continue
		}
		if text := stepText(ev.Steps); text != "" {
			steps = append(steps, InputStep(text))
		}
	}
	return steps
}

// stepIDInUse reports whether events already contains an entry parsing as
// a hop.Envelope whose own StepID is stepID.
func stepIDInUse(events []*proto.StepEvent, stepID string) bool {
	for _, ev := range events {
		if env, ok := hop.Parse(NewestText(ev.Steps)); ok && env.StepID == stepID {
			return true
		}
	}
	return false
}

// retryExec runs req against c, retrying indefinitely with capped
// exponential backoff on failure, except for an answer a2a doesn't allow, which it returns at once. Safe to resend: a failure here always
// means c.Exec never reached a durable commit, since it's a plain in-process
// call with no network hop of its own -- so a retry just resumes the same
// still-PENDING turn exactly where it left off (see Controller.Exec's own
// PENDING-state handling), never re-runs an already-completed one.
func retryExec(ctx context.Context, c *controller.Controller, req *proto.CreateInteractionEvent) (string, error) {
	var b utils.Backoff
	for {
		out, err := rawExec(ctx, c, req)
		if err == nil {
			return out, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if errors.Is(err, a2a.ErrInvalidAgentResponse) || errors.Is(err, harness.ErrActorLost) {
			// An answer a2a doesn't allow is the agent's, and a lost actor never runs again, so running the turn again can't fix either.
			return "", err
		}
		delay := b.Next(err)
		utils.Infof("ax exec failed, retrying in %s: %v", delay, err)
		if err := sleep(ctx, delay); err != nil {
			return "", err
		}
	}
}

// sleep waits for delay or until ctx is done, whichever comes first.
func sleep(ctx context.Context, delay time.Duration) error {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// rawExec runs req against c and returns the concatenated text of the response.
func rawExec(ctx context.Context, c *controller.Controller, req *proto.CreateInteractionEvent) (string, error) {
	var out strings.Builder
	var confirmation *proto.ConfirmationContent
	handler := controller.ExecHandler(func(resp *proto.CreateInteractionResponse) error {
		for _, step := range resp.GetOutputs() {
			contentStep := step.GetContent()
			if contentStep == nil {
				continue
			}
			for _, ct := range contentStep.Content {
				if conf := ct.GetConfirmation(); conf != nil {
					confirmation = conf
				}
				if t := ct.GetText(); t != nil {
					out.WriteString(t.Text)
				}
			}
		}
		return nil
	})
	if err := c.Exec(ctx, req, handler); err != nil {
		return "", invalidAnswer(err)
	}
	if confirmation != nil {
		return "", fmt.Errorf("agent requested approval (%q), which checkpointd does not support: %w", confirmation.GetQuestion(), a2a.ErrInvalidAgentResponse)
	}
	if out.Len() == 0 {
		return "", fmt.Errorf("agent %s produced no output for this turn: %w", req.AgentId, a2a.ErrInvalidAgentResponse)
	}
	return out.String(), nil
}

// InputStep wraps text as a single user content step.
func InputStep(text string) *proto.Step {
	return &proto.Step{
		Type: &proto.Step_Content{
			Content: &proto.ContentStep{
				Role: "user",
				Content: []*proto.Content{{
					Type: &proto.Content_Text{Text: &proto.TextContent{Text: text}},
				}},
			},
		},
	}
}

// recordTaskStatus publishes the task's status best-effort after res, a reply the relay loop just took, when res is a task-shaped reply of the first agent and the status is between stopping points.
// The relay loop judges res before it acts on it, so this only publishes.
func recordTaskStatus(ctx context.Context, b backend, s Session, res *hop.Envelope) error {
	if res.From != s.Agent || res.Data.Type != hop.DataTypeTask {
		// Another agent's status, and a reply that reports no task, such as an outbound call, never become this task's status.
		return nil
	}
	// The log holds res by now, so the task's status is the one the log derives, res included.
	status, err := b.taskStatus(ctx, s)
	if err != nil {
		return err
	}
	// The caller publishes a stopping status, and withdraws a task whose agent answered with a message, since such a reply ends the relay loop.
	if status.Phase != PhaseTask || Stopping(status.State()) {
		return nil
	}
	// A status between stopping points is published best-effort, since the next stopping status supersedes it.
	if err := b.pub.Publish(ctx, s.ID, res.From, status.Input, status.Update, status.Artifacts); err != nil {
		utils.Infof("session %s: publishing task %s: %v", s.ID, s.TaskID, err)
	}
	return nil
}

// judge returns an error wrapping a2a.ErrInvalidAgentResponse when res is an answer a2a doesn't allow, and nil for a valid one or a hop that is no agent's reply.
// a2a-go fails a task on such an answer, and a deterministic agent would give it again, so retrying can't fix it.
func (b backend) judge(ctx context.Context, s Session, res *hop.Envelope) error {
	if res.From == CheckpointdIdentity {
		// A client's message, or a hop checkpointd made such as the cancel turn, is no agent's answer.
		return nil
	}
	if res.Data.Type != hop.DataTypeMessage && res.Data.Type != hop.DataTypeTask {
		// a2a-go's server fails an execution that produced neither a message nor a task, so the relay does too.
		return fmt.Errorf("agent %s's hop of task %s holds neither a message nor a task: %w", res.From, s.TaskID, a2a.ErrInvalidAgentResponse)
	}
	isTask := res.Data.Type == hop.DataTypeTask && res.Data.Task != nil
	// A reply of the first agent to the task's caller or to itself reports this task, while a reply to another agent answers that agent's call.
	reports := isTask && (IsTerminalReply(res) || res.To == res.From)
	switch {
	case res.From != s.Agent && IsTerminalReply(res):
		// Only the task's first agent answers the task's caller, since every other agent answers the agent that called it.
		return fmt.Errorf("agent %s answered the caller of task %s, which only its first agent %s may: %w", res.From, s.TaskID, s.Agent, a2a.ErrInvalidAgentResponse)
	case res.From != s.Agent:
		return nil
	case reports && res.Data.Task.ID != a2a.TaskID(s.TaskID):
		// A report of the task names the task it updates, which is the one checkpointd assigned.
		return fmt.Errorf("agent %s replied with task %q, but checkpointd assigned task %q: %w", res.From, res.Data.Task.ID, s.TaskID, a2a.ErrInvalidAgentResponse)
	case reports && res.Data.Task.Status.State == a2a.TaskStateUnspecified:
		// a2a requires every task to have a state, so the relay never infers one from the reply's shape.
		return fmt.Errorf("agent %s reported task %s without a state: %w", res.From, s.TaskID, a2a.ErrInvalidAgentResponse)
	case isTask || !IsTerminalReply(res):
		return nil
	}
	status, err := b.taskStatus(ctx, s)
	if err != nil {
		return err
	}
	if status.AgentHasTask {
		// a2a allows a plain message as the answer only before a task exists, so a task's answer is a status of the task.
		return fmt.Errorf("agent %s answered task %s, which it replied with before, with a plain message: %w", res.From, s.TaskID, a2a.ErrInvalidAgentResponse)
	}
	return nil
}

// actorIDPrefixBytes is how many bytes of an agent ID ActorID keeps readable.
const actorIDPrefixBytes = 10

// ActorID derives the private Substrate actor ID session sessionID uses for agent, so two sessions never share an actor.
func ActorID(sessionID, agent string) string {
	prefix := agent
	if len(prefix) > actorIDPrefixBytes {
		prefix = prefix[:actorIDPrefixBytes]
	}
	// An agent ID may be namespace/name, and an actor name only allows DNS label characters.
	prefix = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			return r
		}
		return '-'
	}, strings.ToLower(prefix))
	sum := sha256.Sum256([]byte("checkpointd-" + sessionID + "-" + agent))
	// encode 32bytes digest to string using base32 so get
	// a shorter string representation (5bits per char so 52
	// chars w/o padding).
	enc := base32.StdEncoding.WithPadding(base32.NoPadding)
	// 10 + 1 + 52 fit in 63 chars name limit
	return prefix + "-" + strings.ToLower(enc.EncodeToString(sum[:]))
}

// lastHop returns this relay loop's own most recently logged hop and its event, or nil if nothing has been logged for this session yet.
// taskEnded reports instead that checkpointd ended the session's task after its last hop, so the session waits for its first agent's next message.
func lastHop(ctx context.Context, b backend, s Session) (last *hop.Envelope, lastEvent *proto.StepEvent, taskEnded bool, err error) {
	events, err := b.el.EventsBySessionID(ctx, s.ID)
	if err != nil {
		return nil, nil, false, err
	}
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if r, ok := parseRecord(ev); ok && r.TaskEnded != "" && lastEvent == nil {
			return nil, nil, true, nil
		}
		if IsRecord(ev) {
			// checkpointd's own records, such as a relay record, were never relayed.
			continue
		}
		if lastEvent == nil {
			lastEvent = ev
		}
		env, ok := hop.Parse(NewestText(ev.Steps))
		if !ok {
			continue
		}
		return env, lastEvent, false, nil
	}
	return nil, lastEvent, false, nil
}

// harnessOf returns the harness that runs agent's actor in the session.
func harnessOf(s Session, agent string) string {
	if agent == s.Agent && s.Harness != "" {
		return s.Harness
	}
	return agent
}

// relay delivers msg, the client's message the caller admitted, as deliverable returns it, and then does everything a RUNNING session has left, which is also what a replica taking over a crashed one does.
func relay(ctx context.Context, b backend, s Session, msg *hop.Envelope) (*hop.Envelope, error) {
	env, err := deliverable(ctx, b, s, msg)
	if err != nil {
		return nil, err
	}
	if env != nil {
		return driveRelayLoop(ctx, b, s, env)
	}
	utils.Debugf("resuming session %s (%s)", s.ID, s.Agent)
	// A status a crash left unpublished is published by the caller.
	return runRelayLoop(ctx, b, s)
}

// deliverable returns msg, the client's message the caller admitted and addressed, unchanged, or nil when there is none, the task ended or its compensation started, or the log shows its agent already took it.
// The caller decides what is delivered and to whom, so the relay only decides from its log whether the message is still to be delivered.
// It is the only code that makes a client's message a hop, which TestDeliverable_IsTheOnlyDelivery checks.
func deliverable(ctx context.Context, b backend, s Session, msg *hop.Envelope) (*hop.Envelope, error) {
	if msg == nil {
		return nil, nil
	}
	events, err := b.el.EventsBySessionID(ctx, s.ID)
	if err != nil {
		return nil, fmt.Errorf("loading history for session %s: %w", s.ID, err)
	}
	taskID := a2a.TaskID(s.TaskID)
	for _, ev := range events {
		if r, ok := parseRecord(ev); ok && (r.TaskEnded == taskID || r.Compensating == taskID) {
			// An ended task takes no more input, and neither does a canceled one, whose compensation dropped the message.
			return nil, nil
		}
	}
	if stepIDInUse(events, msg.StepID) {
		// The agent took msg before a crash, so the relay loop resumes from its turn instead.
		return nil, nil
	}
	return msg, nil
}

// invalidAnswer returns err wrapping a2a.ErrInvalidAgentResponse when the harness marked it as an answer a2a doesn't allow, and err as it is otherwise.
func invalidAnswer(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Reason == hop.InvalidAgentResponseReason {
			return fmt.Errorf("%w: %w", err, a2a.ErrInvalidAgentResponse)
		}
	}
	return err
}
