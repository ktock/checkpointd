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

package session

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/google/uuid"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay"
	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/internal/kagent"
)

// backend is what the package's helpers act on: the controller that runs the agents' turns, the event log, and the session store.
// It holds none of the SessionsManager's state, so a helper changes only the durable record and the actors, and only the manager's methods change its holders, claims and retries.
type backend struct {
	// relayer runs the sessions' turns, and is the only way to the event log.
	relayer relay.Relayer
	store   *sqlSessionStore
}

// SessionsManager does every operation on this process's sessions, and drives a session it owns through the session's row, which its holder read after its claim.
// It reads a session it doesn't own from the database.
type SessionsManager struct {
	// backend is all the package's helpers act on, so none of them reaches the manager's holders, claims or retries.
	backend
	// mu guards active.
	mu sync.Mutex
	// active has an entry for each session whose holder runs in this process, from before its claim write until it ended.
	// It isn't a lock, since the database claim alone decides the owner, and it only keeps this process from starting a second holder of a session.
	// The entry is the cancel function of the holder's running attempt, and nil between attempts.
	active map[string]context.CancelFunc
	// podName is the owner identity this process records on the sessions it claims.
	podName string
	// podUID is the incarnation of podName this process records with it.
	podUID string
	// resumed is closed once this process resumed the sessions it owns, and nil never waits.
	resumed     chan struct{}
	resumedOnce sync.Once
	// wake makes this process's cancellation loop run a pass at once, and nil wakes nothing.
	wake chan struct{}
	// wakeEnd makes this process's termination loop run a pass at once, and nil wakes nothing.
	wakeEnd chan struct{}
	// drain is closed once this process starts scaling in.
	drain     chan struct{}
	drainOnce sync.Once
}

// New creates the session tables on db, if they don't exist yet, and returns the sessions of a process that records podName and podUID as their owner.
func New(ctx context.Context, r relay.Relayer, db *sql.DB, dialect, podName, podUID string) (*SessionsManager, error) {
	store, err := newSQLSessionStore(ctx, db, dialect)
	if err != nil {
		return nil, err
	}
	return &SessionsManager{backend: backend{relayer: r, store: store}, active: map[string]context.CancelFunc{}, podName: podName, podUID: podUID, resumed: make(chan struct{}), wake: make(chan struct{}, 1), wakeEnd: make(chan struct{}, 1), drain: make(chan struct{})}, nil
}

// MarkResumed lets requests claim sessions, which they wait for until this process resumed the sessions it owns.
func (ss *SessionsManager) MarkResumed() {
	if ss.resumed != nil {
		ss.resumedOnce.Do(func() { close(ss.resumed) })
	}
}

// waitResumed waits until this process resumed the sessions it owns, so a session a request claims is never also taken by that resume.
// The server serves before it resumes, since a resumed agent reads other agents' cards from it.
func (ss *SessionsManager) waitResumed(ctx context.Context) error {
	if ss.resumed == nil {
		return nil
	}
	select {
	case <-ss.resumed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wake returns the channel that asks this process's cancellation loop to run a pass at once.
func (ss *SessionsManager) Wake() <-chan struct{} {
	return ss.wake
}

// TerminationWake returns the channel that asks this process's termination loop to run a pass at once.
func (ss *SessionsManager) TerminationWake() <-chan struct{} {
	return ss.wakeEnd
}

// wakeTerminations makes this process's termination loop run a pass at once, unless one is already due.
func (ss *SessionsManager) wakeTerminations() {
	if ss.wakeEnd == nil {
		return
	}
	select {
	case ss.wakeEnd <- struct{}{}:
	default:
	}
}

// wakeSalvage makes this process's cancellation loop run a pass at once, unless one is already due.
func (ss *SessionsManager) wakeSalvage() {
	if ss.wake == nil {
		return
	}
	select {
	case ss.wake <- struct{}{}:
	default:
	}
}

// StartDrain makes this process take no new session, and makes every holder waiting to retry stop without releasing its session.
func (ss *SessionsManager) StartDrain() {
	ss.drainOnce.Do(func() { close(ss.drain) })
}

// Draining reports whether this process is scaling in.
func (ss *SessionsManager) Draining() bool {
	select {
	case <-ss.drain:
		return true
	default:
		return false
	}
}

// Active returns how many sessions this process holds.
func (ss *SessionsManager) Active() int {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return len(ss.active)
}

// PodChecker reports whether a pod named podName with exactly uid exists and has not failed, and an error never means it is gone.
type PodChecker interface {
	PodExists(ctx context.Context, namespace, podName, uid string) (bool, error)
}

// Contexts returns each session that has not terminated, mapped to its first agent.
func (ss *SessionsManager) Contexts(ctx context.Context) (map[string]string, error) {
	return ss.store.ListSessions(ctx)
}

// Ping reports whether the database that records the sessions answers.
func (ss *SessionsManager) Ping(ctx context.Context) error {
	return ss.store.Ping(ctx)
}

// Resume takes over every session this process's pod name still owns, each in its own goroutine, which drives the session until it released it.
// It runs once on startup, so a restart picks up every relay loop the pod was driving, and it never touches a session that terminated or that someone else owns.
func (ss *SessionsManager) Resume(ctx context.Context, tasks Recorder) error {
	pageToken := ""
	for {
		owned, next, err := ss.store.ListResumableSessions(ctx, pageToken, ss.podName)
		if err != nil {
			return fmt.Errorf("listing resumable sessions: %w", err)
		}
		for _, sess := range owned {
			go ss.takeOverLeftover(ctx, sess.id, op{kind: opTakeOver, tasks: tasks, ownerUID: sess.ownerUID})
		}
		if next == "" {
			return nil
		}
		pageToken = next
	}
}

// takeOverLeftover runs the takeover o of session id, which an earlier incarnation of this pod left owned, once no other holder of this process has the session.
// Nothing lists such a session again, so the takeover waits for its turn instead of giving up, and only a draining process stops waiting, which leaves the session to the next restart.
func (ss *SessionsManager) takeOverLeftover(ctx context.Context, id string, o op) {
	var b utils.Backoff
	for {
		if _, _, err := ss.drive(ctx, id, o); !errors.Is(err, errAlreadyDriven) {
			return
		}
		// Another holder of this process has the session, such as a request whose claim the leftover owner refuses, and it ends soon.
		t := time.NewTimer(b.Next(errAlreadyDriven))
		select {
		case <-t.C:
		case <-ss.drain:
			t.Stop()
			return
		}
	}
}

// Salvage starts a holder to take over every session whose owner incarnation is not a live pod, as checker reports pods of namespace, and returns how many holders it started.
func (ss *SessionsManager) Salvage(ctx context.Context, tasks Recorder, checker PodChecker, namespace string) (int, error) {
	owners, err := ss.store.ListDistinctActiveOwners(ctx)
	if err != nil {
		return 0, fmt.Errorf("salvage: listing distinct active owners: %w", err)
	}
	taken := 0
	for _, owner := range owners {
		if owner.pod == ss.podName && owner.uid == ss.podUID {
			continue // We're obviously alive.
		}
		alive, err := checker.PodExists(ctx, namespace, owner.pod, owner.uid)
		if err != nil {
			// An ambiguous answer never counts as gone, so the next sweep checks the owner again.
			utils.Infof("salvage: checking pod %s/%s (uid %s): %v", namespace, owner.pod, owner.uid, err)
			continue
		}
		if alive {
			continue
		}
		pageToken := ""
		for {
			owned, next, err := ss.store.ListSessionsOwnedByPodUID(ctx, pageToken, owner.pod, owner.uid)
			if err != nil {
				return taken, fmt.Errorf("salvage: listing sessions owned by %s (uid %s): %w", owner.pod, owner.uid, err)
			}
			for _, sess := range owned {
				utils.Infof("salvage: session %s orphaned (previous owner %s/%s no longer live), so %s/%s starts a holder to take it over", sess.id, owner.pod, owner.uid, ss.podName, ss.podUID)
				go ss.drive(ctx, sess.id, op{kind: opTakeOver, tasks: tasks, ownerUID: owner.uid})
				taken++
			}
			if next == "" {
				break
			}
			pageToken = next
		}
	}
	return taken, nil
}

// ServeCancellations claims every session nobody owns whose current task has a cancellation request, resumes it to serve the request, and returns how many it claimed.
// Nothing else needs an owner here, since a holder only releases a session with nothing left to do.
func (ss *SessionsManager) ServeCancellations(ctx context.Context, tasks Recorder) (int, error) {
	ids, err := ss.store.ListReleasedCancellations(ctx)
	if err != nil {
		return 0, fmt.Errorf("salvage: listing released cancellations: %w", err)
	}
	return ss.startEach(ctx, ids, op{kind: opServeCancel, tasks: tasks}), nil
}

// ServeTerminations claims every session nobody owns that is marked TERMINATING, resumes it to finish its teardown, and returns how many it claimed.
// The mark is End's request, which a session's owner serves at its next checkpoint, so only a session nobody owns needs this loop.
func (ss *SessionsManager) ServeTerminations(ctx context.Context, tasks Recorder) (int, error) {
	ids, err := ss.store.ListReleasedTerminations(ctx)
	if err != nil {
		return 0, fmt.Errorf("salvage: listing released terminations: %w", err)
	}
	return ss.startEach(ctx, ids, op{kind: opServeEnd, tasks: tasks}), nil
}

// SyncTaskStore claims every session nobody owns whose task store is behind its event log, brings the store up to date, and returns how many it claimed.
// The store only follows the log, so a session is released whether or not the store took what it holds, and this sweep catches the store up afterwards.
func (ss *SessionsManager) SyncTaskStore(ctx context.Context, tasks Recorder) (int, error) {
	ids, err := ss.store.ListUnpublishedSessions(ctx)
	if err != nil {
		return 0, fmt.Errorf("task store sync: listing unpublished sessions: %w", err)
	}
	return ss.startEach(ctx, ids, op{kind: opSync, tasks: tasks}), nil
}

// startEach starts a holder for o on each session of ids, which nobody owned when listed, and returns how many holders it started.
// Each holder claims, works and releases on its own, and a session it couldn't finish is listed again by a later sweep.
func (ss *SessionsManager) startEach(ctx context.Context, ids []string, o op) int {
	for _, id := range ids {
		go ss.drive(ctx, id, o)
	}
	return len(ids)
}

// EndIdle starts a holder for every session that idled since before cutoff, which tears the session down when its last task ended, and returns how many holders it started.
func (ss *SessionsManager) EndIdle(ctx context.Context, tasks Recorder, cutoff time.Time) (int, error) {
	ids, err := ss.store.ListIdleSessions(ctx, cutoff)
	if err != nil {
		return 0, err
	}
	return ss.startEach(ctx, ids, op{kind: opEndIdle, tasks: tasks, cutoff: cutoff}), nil
}

// DeleteExpired starts a holder for every session that terminated before cutoff, which deletes the session with its tasks and history, and returns how many holders it started.
func (ss *SessionsManager) DeleteExpired(ctx context.Context, tasks Recorder, cutoff time.Time) (int, error) {
	ids, err := ss.store.ListExpiredSessions(ctx, cutoff)
	if err != nil {
		return 0, err
	}
	return ss.startEach(ctx, ids, op{kind: opExpire, tasks: tasks, cutoff: cutoff}), nil
}

// Recorder writes task status into the task store that serves it to clients.
// checkpointd decides only from its session tables and event log, so a write that failed leaves the store behind until a later publish writes it again.
// sqlTaskRecorder writes checkpointd_tasks, and kagent.RemoteTaskStore writes kagent's TaskStore.
// It must never change a task the store holds as ended, since writes reach it in no guaranteed order.
type Recorder interface {
	// RecordCall copies what recording later needs from the incoming call onto msg, so it survives with msg in the event log.
	RecordCall(ctx context.Context, msg *a2a.Message)
	// Accept asks the store to take input before any agent runs it, and reports whether the store accepted it or refused it for good.
	// An error is a failure that asking again may fix, so a refusal is never an error.
	Accept(ctx context.Context, sessionID, agent string, input *a2a.Message, taskID, assignedTaskID string) (bool, error)
	// Withdraw ends the task Accept recorded, whose first agent answered with a message instead of a task, in one attempt.
	Withdraw(ctx context.Context, sessionID, agent string, input *a2a.Message, assignedTaskID string) error
	// Publish applies update, agent's latest status of its task with the artifacts it holds for it, as agent's reply to input in one attempt, and is safe to repeat.
	// The store builds the task a client sees from it, as a2a-go's server does from an agent's status update.
	Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error
	// Task returns agent's task taskID of session sessionID as the store holds it, which is what a client is answered with.
	Task(ctx context.Context, sessionID, agent string, taskID a2a.TaskID) (*a2a.Task, error)
}

// errPublishRejected is wrapped by an error of Publish or Withdraw that retrying can never fix, which only a task that ended or a store that no longer holds its context answers.
var errPublishRejected = kagent.ErrRejected

// BuiltinTaskStore is a Recorder whose store checkpointd owns, so the store serves GetTask and ListTasks and checkpointd's retention deletes from it.
// Without it, checkpointd serves GetTask from its session tables and event log, and ListTasks is unsupported.
type BuiltinTaskStore interface {
	// Get returns task taskID of agent with historyLength messages of its history.
	Get(ctx context.Context, taskID a2a.TaskID, agent string, historyLength *int) (*a2a.Task, error)
	// List lists agent's tasks.
	List(ctx context.Context, agent string, req *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error)
	// DeleteSession deletes the tasks of session sessionID, which retention deletes.
	DeleteSession(ctx context.Context, sessionID string) error
}

// PodName returns the owner identity this process records on the sessions it claims.
func (ss *SessionsManager) PodName() string {
	return ss.podName
}

// Deliver delivers msg from the client to agent's session sessionID, once this process resumed its own sessions, and tasks records the session's task status.
// msg continues the session's current task when it carries the task's ID, and starts the context's next task, creating the session for the context's first one, when it carries none.
// It returns the task's answer once the holder released the session, or once the task store accepted msg with returnImmediately, while the holder keeps going.
// harness runs agent's actor in a session msg creates, and an empty one is agent's own.
func (ss *SessionsManager) Deliver(ctx context.Context, sessionID, agent, harness string, msg *a2a.Message, returnImmediately bool, tasks Recorder) (a2a.SendMessageResult, error) {
	if err := ss.waitResumed(ctx); err != nil {
		return nil, err
	}
	if msg.TaskID == "" {
		taskID, reply, err := ss.await(ctx, sessionID, op{kind: opCreate, tasks: tasks, agent: agent, harness: harness, msg: msg, returnImmediately: returnImmediately})
		// A session the context already has, or one this process drives, takes msg as the context's next task.
		if !errors.Is(err, errDuplicateSessionID) && !errors.Is(err, errAlreadyDriven) {
			if err != nil {
				return nil, err
			}
			return ss.answer(ctx, sessionID, taskID, reply, agent, tasks, returnImmediately)
		}
	}
	// A draining process claims nothing new.
	if ss.Draining() {
		return nil, fmt.Errorf("checkpointd instance %s is draining for scale-in, not accepting new work for session %s: %w", ss.podName, sessionID, a2a.ErrInvalidRequest)
	}
	taskID, reply, err := ss.await(ctx, sessionID, op{kind: opMessage, tasks: tasks, agent: agent, msg: msg, returnImmediately: returnImmediately})
	if errors.Is(err, errAlreadyDriven) {
		return nil, fmt.Errorf("session %s is already processing a message: %w", sessionID, a2a.ErrUnsupportedOperation)
	}
	if err != nil {
		return nil, err
	}
	return ss.answer(ctx, sessionID, taskID, reply, agent, tasks, returnImmediately)
}

// RequestCancel records a cancellation of agent's task taskID, and waits until the task ended and the task store, which tasks writes, took the end.
// It returns the task as the store holds it only if it ended canceled.
func (ss *SessionsManager) RequestCancel(ctx context.Context, taskID a2a.TaskID, agent string, tasks Recorder) (*a2a.Task, error) {
	t, _, err := ss.task(ctx, taskID, agent)
	if err != nil {
		return nil, err
	}
	if !t.ended {
		if err := ss.store.RequestCancel(ctx, taskID, t.sessionID); err != nil {
			return nil, err
		}
		// This process's cancellation loop runs a pass at once, so a session nobody owns is served without waiting for its next tick.
		ss.wakeSalvage()
	}
	for {
		// The task store must hold the end first, since the answer is read from it and a client such as kagent's gateway answers from it.
		if t.ended && t.endPublished {
			if err := cancelAnswer(taskID, t.endState); err != nil {
				return nil, err
			}
			return tasks.Task(ctx, t.sessionID, agent, taskID)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(cancelPollInterval):
		}
		if t, _, err = ss.task(ctx, taskID, agent); err != nil {
			return nil, err
		}
	}
}

// End records the teardown of agent's session sessionID, which ends any task it still runs, and reports whether the session terminated by now, and an empty agent matches any.
// The session's owner serves the request at its next checkpoint, and ServeTerminations serves it while nobody owns the session.
func (ss *SessionsManager) End(ctx context.Context, sessionID, agent string) (bool, error) {
	if err := ss.waitResumed(ctx); err != nil {
		return false, err
	}
	row, err := ss.store.GetSession(ctx, sessionID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && agent != "" && row.ownerAgent != agent) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking session %s: %w", sessionID, err)
	}
	if row.state == sessionStateTerminated {
		return true, nil
	}
	// The mark is the request, and it only changes a RUNNING session, so marking again changes nothing.
	marked, err := ss.store.MarkTerminating(ctx, sessionID)
	if err != nil {
		return false, err
	}
	ss.wakeTerminations()
	if marked {
		// A holder in this process stops the turn it ran before the mark, and every later attempt serves the mark, so only the call that marked cancels.
		ss.cancelRunning(sessionID)
	}
	return ss.terminated(ctx, sessionID)
}

// TaskEnded reports whether agent's task taskID ended, and returns the task's session, which is its context.
// The session tables record the end once the session's holder synced it, so a task that just ended reads as running until its holder lets the session go.
func (ss *SessionsManager) TaskEnded(ctx context.Context, taskID a2a.TaskID, agent string) (bool, string, error) {
	t, _, err := ss.task(ctx, taskID, agent)
	if err != nil {
		return false, "", err
	}
	return t.ended, t.sessionID, nil
}

// release gives up this process's claim on session id, and wakes this process's loops, which serve any request the session still has.
func (ss *SessionsManager) release(ctx context.Context, id string) error {
	if _, err := ss.store.ReleaseSession(ctx, id, ss.podName, ss.podUID); err != nil {
		return err
	}
	ss.wakeSalvage()
	ss.wakeTerminations()
	return nil
}

// opKind is the claim a holder makes and the step it takes right after, before its attempts.
type opKind int

const (
	// opCreate creates the session with its first task, whose first message is the op's msg.
	opCreate opKind = iota
	// opMessage claims the session for the op's msg, which continues the current task or starts the next one.
	opMessage
	// opServeEnd claims the session, which nobody owns and End marked TERMINATING, so the attempts finish its teardown.
	opServeEnd
	// opEndIdle claims the session when nothing changed it since the op's cutoff, and tears it down when its last task ended.
	opEndIdle
	// opTakeOver claims the session from the op's ownerUID, an owner incarnation that is gone.
	opTakeOver
	// opServeCancel claims the session, which nobody owns, so the attempts serve its cancellation request.
	opServeCancel
	// opSync claims the session, which nobody owns, so the attempts bring the task store up to date with its log.
	opSync
	// opExpire claims the session when it terminated before the op's cutoff, and deletes it with its tasks and its history.
	opExpire
)

// op is what a holder does for its caller, which is data rather than code, so no caller changes how a holder claims or runs.
type op struct {
	kind  opKind
	tasks Recorder
	// agent is the agent msg is for.
	agent string
	// harness runs agent's actor in a session opCreate creates, and an empty one is agent's own.
	harness string
	// msg is the client's message of opCreate and opMessage.
	msg *a2a.Message
	// cutoff is the time since which an opEndIdle session must not have changed.
	cutoff time.Time
	// ownerUID is the owner incarnation that opTakeOver claims the session from.
	ownerUID string
	// returnImmediately answers a request once the task store accepted its message, instead of once the holder released the session.
	returnImmediately bool
}

// errDraining is the answer to an op whose claim a draining process could not finish.
var errDraining = errors.New("checkpointd instance is draining for scale-in")

// errMaybeRecorded answers a request whose write a draining process could not settle, so its restart may still run the request.
var errMaybeRecorded = fmt.Errorf("%w before it learned whether the request was recorded, so the request may still run after the restart", errDraining)

// drive is the holder of session id for o: it claims the session, takes o's step, runs its attempts, and returns the request's answer once it released the session, the session is gone, or the process drains.
// The answer is the task a client's message belongs to and the reply of the attempt that ended the holder, which is nil when no attempt returned, or the error that refused the request.
// It returns errAlreadyDriven, and runs nothing, when this process drives the session already, so this process never claims a session twice.
// The task store accepts a client's message before any attempt, and a request that returns immediately gets its answer then, while the attempts go on in a goroutine.
// A caller that doesn't wait for the answer runs drive as a goroutine.
func (ss *SessionsManager) drive(ctx context.Context, id string, o op) (a2a.TaskID, *hop.Envelope, error) {
	// A holder outlives the request or sweep that started it, so only End's interrupt of an attempt and draining stop it.
	ctx = context.WithoutCancel(ctx)
	// The holder is recorded before its claim write, and removed from the active ones when it ends.
	ss.mu.Lock()
	if _, active := ss.active[id]; active {
		ss.mu.Unlock()
		return "", nil, errAlreadyDriven
	}
	ss.active[id] = nil
	ss.mu.Unlock()
	leave := func() {
		ss.mu.Lock()
		defer ss.mu.Unlock()
		delete(ss.active, id)
	}
	// The holder ends when drive returns, except that attempts going on in a goroutine end it when they do.
	detached := false
	defer func() {
		if !detached {
			leave()
		}
	}()
	// row is the session's row as the holder read it after its claim, whose static columns name the session, its task and its agent.
	row, taskID, err := ss.claimAndRecord(ctx, id, o)
	if row == nil || err != nil {
		if err != nil && o.msg == nil {
			// Nobody gets the answer of a holder that serves no client's message, so its error is logged.
			utils.Infof("session %s: %v", id, err)
		}
		return taskID, nil, err
	}
	// The task store's approval of a client's message comes before any attempt, so no attempt asks it.
	if err := ss.admitPending(ctx, row, o); err != nil {
		if o.msg == nil {
			utils.Infof("session %s: %v", id, err)
		}
		return taskID, nil, err
	}
	if o.returnImmediately {
		detached = true
		go func() {
			defer leave()
			ss.attempts(ctx, id, row, o)
		}()
		return taskID, nil, nil
	}
	reply, err := ss.attempts(ctx, id, row, o)
	return taskID, reply, err
}

// await runs the holder of session id for o and returns its answer, or ctx's error once the client stopped waiting, while the holder goes on.
func (ss *SessionsManager) await(ctx context.Context, id string, o op) (a2a.TaskID, *hop.Envelope, error) {
	type answer struct {
		taskID a2a.TaskID
		reply  *hop.Envelope
		err    error
	}
	// The holder's one answer is drive's result, which has room in the channel whether or not the client still waits.
	done := make(chan answer, 1)
	go func() {
		// The holder outlives the request, so the client's cancellation only ends the wait below.
		taskID, reply, err := ss.drive(ctx, id, o)
		done <- answer{taskID, reply, err}
	}()
	select {
	case a := <-done:
		return a.taskID, a.reply, a.err
	case <-ctx.Done():
		return "", nil, ctx.Err()
	}
}

// admitPending asks the task store to accept the client's message that the session of row holds and the store has not answered, and records the answer before anything acts on it.
// The task store must accept every client's message before any agent gets it, so only drive calls admitPending, before any attempt runs, which TestAdmit_IsTheOnlyGate checks.
// A session that is no longer RUNNING still has its message's answer settled, since its teardown ends a task the store holds, and a crash may have hidden that the store accepted it.
// A refusal releases the session, which has nothing to do for the message, and every other error is retried until the store answers or the process drains.
// A draining process leaves the session claimed, and its restart's holder admits the message again.
func (ss *SessionsManager) admitPending(ctx context.Context, row *sessionRow, o op) error {
	accepted := false
	if !ss.retry(ctx, func() error {
		fresh, err := ss.store.GetSession(ctx, row.id)
		if errors.Is(err, sql.ErrNoRows) {
			accepted = true
			return nil
		}
		if err != nil {
			return fmt.Errorf("loading session %s: %w", row.id, err)
		}
		if fresh.admission != "" {
			// A message the store already answered was asked about by an earlier holder, which answered its request.
			accepted = true
			return nil
		}
		accepted, err = acceptInput(ctx, ss.backend, o.tasks, fresh)
		return err
	}) {
		return errNoAnswer
	}
	if accepted {
		return nil
	}
	if !ss.retry(ctx, func() error {
		return ss.settle(ctx, row, o.tasks, false)
	}) {
		// A draining process leaves the session to its restart, which finds the refusal recorded.
		utils.Infof("session %s: releasing after the task store's refusal: draining", row.id)
	}
	return fmt.Errorf("task %s of context %s: %w", row.taskID, row.id, errRefused)
}

// errRefused answers a request whose message the task store refused for good, which the log records.
var errRefused = errors.New("the task store refused the message")

// attempts runs the attempts of the holder of row's session, which drive claimed and admitted for o, and returns the reply of the attempt that ended them, or errNoAnswer when the process drained first.
// Each attempt reads the session's state and decides what to do from it, so an attempt does exactly what a replica that took the session over after a crash does, from the durable record alone.
// A RUNNING session is relayed, and every session but a gone one is then settled, which tears a TERMINATING one down and releases it.
// Any error waits with backoff and runs the next attempt, and the attempts end only once the session is released or its row is gone.
// A draining process stops without releasing, which leaves the session to its restart or salvage, as a crash does.
// So whatever the attempts are doing when the process dies, the durable record is one that the next attempt handles, and nothing a caller does changes what they do.
func (ss *SessionsManager) attempts(ctx context.Context, id string, row *sessionRow, o op) (last *hop.Envelope, answerErr error) {
	var b utils.Backoff
	for {
		// Each attempt runs in its own function, so its context is canceled by defer however the attempt ends.
		stopped := func() bool {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			// The manager's mu guards the entry, since End reads it from another goroutine.
			ss.mu.Lock()
			ss.active[id] = cancel
			ss.mu.Unlock()
			// The attempt returns nil once the attempts are done, and otherwise the error the next attempt retries after the backoff.
			err := func() error {
				// The state is the only value of the row that another replica changes while this one holds it.
				fresh, err := ss.store.GetSession(ctx, row.id)
				if errors.Is(err, sql.ErrNoRows) {
					return nil
				}
				if err != nil {
					return fmt.Errorf("loading session %s: %w", row.id, err)
				}
				// A session that is no longer RUNNING runs no turn, not even one a crash left pending.
				state, reply := fresh.state, (*hop.Envelope)(nil)
				if state == sessionStateRunning {
					// The relay delivers the session's message only once the row records the store's acceptance.
					var msg *hop.Envelope
					if fresh.admission == admissionAccepted {
						msg = fresh.message
					}
					reply, err = ss.relayer.Run(ctx, row.relaySession(), msg, o.tasks, func(ctx context.Context) error { return isSessionAlive(ctx, ss.backend, row) })
					switch {
					case errors.Is(err, errGone):
						return nil
					case errors.Is(err, errTerminating):
						state = sessionStateTerminating
					case errors.Is(err, harness.ErrActorLost):
						// A lost actor never runs again, so its task fails and the session ends, both in one write.
						utils.Infof("session %s: task %s fails and the session ends, since an actor it needs is lost: %v", row.id, row.taskID, err)
						if err := ss.store.EndLost(ctx, row.id, a2a.TaskID(row.taskID)); err != nil {
							return err
						}
						state = sessionStateTerminating
					case err != nil:
						return err
					}
				}
				// settle outlives the attempt's turn, so a session whose turn End canceled is still torn down.
				if err := ss.settle(context.WithoutCancel(ctx), row, o.tasks, state == sessionStateTerminating); err != nil {
					return err
				}
				last = reply
				return nil
			}()
			if err == nil {
				return true
			}
			delay := b.Next(err)
			utils.Infof("session %s: not stopped yet, so it is resumed in %s: %v", row.id, delay, err)
			t := time.NewTimer(delay)
			defer t.Stop()
			select {
			case <-t.C:
			case <-ctx.Done():
			case <-ss.drain:
				// A draining process leaves the session unsettled, so no attempt answered the request.
				answerErr = errNoAnswer
				return true
			}
			return false
		}()
		if stopped {
			return last, answerErr
		}
	}
}

// settle lets row's session go after an attempt: it tears the session down when it is terminating, brings the task store up to date, and releases the session.
// It is the only caller of DeleteActors and syncTasks, which TestDeleteActors_OnlyInSettle and TestSyncTasks_OnlyInSettle check, so every holder lets a session go the same way.
// Every stopping status ends the relay loop, so no status waits for the store longer than its attempt, and a request is answered only after the release.
// A torn-down session is marked TERMINATED only after the store took its end, since nothing resumes a TERMINATED session, so a crash in between leaves a TERMINATING session its next holder settles.
// A session whose row is gone has nothing left to settle, so settle returns nil for it.
func (ss *SessionsManager) settle(ctx context.Context, row *sessionRow, tasks Recorder, terminating bool) error {
	if terminating {
		utils.Infof("session %s (%s): tearing down the TERMINATING session", row.id, row.ownerAgent)
		// A deletion that fails leaves the session TERMINATING, so the holder retries the teardown.
		if err := ss.relayer.DeleteActors(ctx, row.relaySession()); err != nil {
			return err
		}
	}
	_, err := syncTasks(ctx, ss.backend, tasks, row)
	if errors.Is(err, errGone) {
		return nil
	}
	if err != nil {
		return err
	}
	if terminating {
		if err := ss.store.TerminateSession(ctx, row.id); err != nil {
			return fmt.Errorf("terminating session %s: %w", row.id, err)
		}
	}
	return ss.release(ctx, row.id)
}

// claimAndRecord makes o's claim write on session id and takes o's step, such as recording a client's message, and returns the session's row when this process owns it, and the task a client's message belongs to.
// A step that fails, or finds nothing to do, gives the claim back and returns its error, which answers a client's message, and which the next pass of a loop or retention retries.
// It runs in the holder's goroutine, so only that goroutine acts on the session while this process owns it.
func (ss *SessionsManager) claimAndRecord(ctx context.Context, id string, o op) (row *sessionRow, taskID a2a.TaskID, err error) {
	if o.kind == opCreate {
		return ss.createSession(ctx, id, o)
	}
	// undo gives the claim back, and a process that drains first keeps it for its restart.
	undo := false
	defer func() {
		if undo && !ss.retry(ctx, func() error { return ss.release(ctx, id) }) {
			err = errors.Join(err, errDraining)
		}
	}()
	row, err = ss.claimRow(ctx, id, o)
	if err != nil {
		return nil, "", err
	}
	if row == nil {
		if o.kind == opMessage {
			return nil, "", fmt.Errorf("session %s is already processing a message: %w", id, a2a.ErrUnsupportedOperation)
		}
		return nil, "", nil
	}
	taskID = a2a.TaskID(row.taskID)
	switch o.kind {
	case opMessage:
		out, taskID, err := ss.recordMessage(ctx, row, o)
		// A refused message leaves nothing to do, so the claim is given back as it is taken.
		undo = err != nil && out != nil
		if undo {
			return nil, taskID, err
		}
		return out, taskID, err
	case opEndIdle:
		// Every step is safe to repeat, so a failed one undoes the claim and the next sweep takes the session again.
		ended, err := taskEnded(ctx, ss.backend, row)
		if err != nil || !ended {
			// A session whose task still runs or waits for input isn't idle, so the claim is undone.
			undo = true
			return nil, taskID, err
		}
		// A crash before the teardown finishes leaves a TERMINATING session, which resuming or salvage tears down.
		if _, err := ss.store.MarkTerminating(ctx, id); err != nil {
			// A mark that took effect leaves a TERMINATING session nobody owns, which the termination loop tears down.
			undo = true
			return nil, taskID, err
		}
	case opExpire:
		// The tasks go first, so a crash in between leaves an owned TERMINATED session, which a restart or salvage releases for a later sweep.
		if owned, ok := o.tasks.(BuiltinTaskStore); ok {
			if err := owned.DeleteSession(ctx, id); err != nil {
				undo = true
				return nil, taskID, err
			}
		}
		if _, err := ss.store.DeleteOwnedSession(ctx, id, ss.podName, ss.podUID); err != nil {
			// Releasing a session whose deletion took effect changes nothing, and a later sweep deletes one that is left.
			undo = true
			return nil, taskID, err
		}
		// Nothing is left to drive, so the holder ends here.
		return nil, taskID, nil
	}
	return row, taskID, nil
}

// claimRow makes o's claim write on session id and returns the session's row once this process owns it, or nil when the claim didn't take effect.
func (ss *SessionsManager) claimRow(ctx context.Context, id string, o op) (*sessionRow, error) {
	var claimed bool
	var err error
	switch o.kind {
	case opMessage, opServeEnd, opServeCancel, opSync:
		claimed, err = ss.store.ClaimSession(ctx, id, ss.podName, ss.podUID)
	case opEndIdle:
		// A message that claimed the session after cutoff makes this claim fail.
		claimed, err = ss.store.ClaimIdleSession(ctx, id, ss.podName, ss.podUID, o.cutoff)
	case opExpire:
		claimed, err = ss.store.ClaimExpiredSession(ctx, id, ss.podName, ss.podUID, o.cutoff)
	case opTakeOver:
		claimed, err = ss.store.ClaimOrphanedSession(ctx, id, ss.podName, ss.podUID, o.ownerUID)
	}
	if err == nil {
		if !claimed {
			return nil, nil
		}
		// The row is read only once this process owns the session, since another owner may have started the context's next task.
		return ss.claimedRow(ctx, id)
	}
	// A failed write may still have taken effect, so the row it left settles the outcome.
	row, settled := ss.settledRow(ctx, id)
	if !settled {
		return nil, errDraining
	}
	// Only this goroutine claims the session in this process, so the row names this process exactly when the write took effect.
	if !ss.ownedBy(row) {
		return nil, nil
	}
	return row, nil
}

// createRow writes session id with bootstrap as its first task, and returns the session's row once this process created it.
func (ss *SessionsManager) createRow(ctx context.Context, id string, o op, bootstrap *hop.Envelope) (*sessionRow, error) {
	err := ss.store.CreateSession(ctx, id, string(bootstrap.TaskID), o.agent, o.harness, ss.podName, ss.podUID, bootstrap)
	if errors.Is(err, errDuplicateSessionID) {
		// A duplicate means the context already has a session, created by this or another replica.
		return nil, err
	}
	if err == nil {
		row, err := ss.claimedRow(ctx, id)
		if errors.Is(err, errDraining) {
			// The session exists, so the restart runs the request.
			return nil, errMaybeRecorded
		}
		return row, err
	}
	// A failed write may still have taken effect, so the row it left settles the outcome.
	row, settled := ss.settledRow(ctx, id)
	if !settled {
		return nil, errMaybeRecorded
	}
	if row == nil {
		return nil, fmt.Errorf("creating session: %w", err)
	}
	// The row is this write's exactly when it names this process and this task, since the task ID is new.
	if !ss.ownedBy(row) || row.taskID != string(bootstrap.TaskID) {
		return nil, errDuplicateSessionID
	}
	return row, nil
}

// createSession creates session id with o's first task, and returns the session's row once this process owns it, and the task.
// The task is durable once CreateSession wrote it, so every error after that leaves the request to the holder, except the task store's refusal, which is the request's answer.
func (ss *SessionsManager) createSession(ctx context.Context, id string, o op) (*sessionRow, a2a.TaskID, error) {
	bootstrap := newBootstrap(o.agent, o.msg)
	bootstrap.TaskID = a2a.NewTaskID()
	row, err := ss.createRow(ctx, id, o, bootstrap)
	if err != nil {
		return nil, "", err
	}
	// The first attempt asks the task store about the task, as every attempt does.
	return row, bootstrap.TaskID, nil
}

// recordMessage takes o's msg into the session of row, which this process just claimed, and returns the row the attempts drive and the task msg belongs to.
// A check that refuses msg answers the request with err at once, and the attempts release the session.
func (ss *SessionsManager) recordMessage(ctx context.Context, row *sessionRow, o op) (out *sessionRow, taskID a2a.TaskID, err error) {
	msg := o.msg
	taskID = a2a.TaskID(row.taskID)
	defer func() {
		if err != nil {
			// A refused message still leaves the claimed session to the attempts, which release it.
			out = row
		}
	}()
	// A context belongs to the agent that started it.
	if row.ownerAgent != o.agent {
		return nil, taskID, fmt.Errorf("context %s belongs to another agent: %w", row.id, a2a.ErrInvalidParams)
	}
	// A session that ended before this claim takes no more messages, since its actors are gone.
	if row.state != sessionStateRunning {
		return nil, taskID, fmt.Errorf("context %s has ended: %w", row.id, a2a.ErrUnsupportedOperation)
	}
	if msg.TaskID != "" && string(msg.TaskID) != row.taskID {
		// A context's earlier tasks take no more input.
		return nil, taskID, a2a.ErrUnsupportedOperation
	}
	// The claimed session was released after its holder synced the log's end into the task's row, so the row says whether the task ended.
	current, err := ss.store.SessionTask(ctx, a2a.TaskID(row.taskID))
	if err != nil {
		return nil, taskID, err
	}
	if msg.TaskID != "" && current.ended {
		// The task may have ended since the caller checked it, which only the claim now keeps from changing.
		return nil, taskID, a2a.ErrUnsupportedOperation
	}
	// A turn still in flight takes no message, so the session must be paused before msg becomes durable, even when its task's status was never recorded.
	// A task the store rejected never ran a turn, so nothing is in flight.
	if !current.rejected {
		if _, err := ss.relayer.PausedAgent(ctx, row.relaySession()); err != nil {
			return nil, taskID, fmt.Errorf("session %s: %w: %w", row.id, err, a2a.ErrUnsupportedOperation)
		}
	}
	nextTask := msg.TaskID == ""
	if nextTask {
		// A context runs its tasks one after another, so a task waiting for input must be answered or canceled before the next one starts.
		if !current.ended {
			return nil, taskID, fmt.Errorf("task %s of context %s has not ended, so answer or cancel it before starting another task: %w", row.taskID, row.id, a2a.ErrUnsupportedOperation)
		}
		// A message without a task ID starts the context's next task, under a task ID checkpointd assigns.
		bootstrap := newBootstrap(o.agent, msg)
		bootstrap.TaskID = a2a.NewTaskID()
		startErr := ss.store.StartSessionTask(ctx, row.id, string(bootstrap.TaskID), bootstrap)
		// The row is read again, since it names the next task exactly when the write took effect.
		reread, readErr := ss.claimedRow(ctx, row.id)
		if readErr != nil {
			// No row is left to drive, since the session is gone or left to the restart of a draining process.
			row = nil
			if errors.Is(readErr, errDraining) {
				// The write may have taken effect, so the restart may run the next task.
				readErr = errMaybeRecorded
			}
			return nil, taskID, readErr
		}
		row = reread
		if row.taskID != string(bootstrap.TaskID) {
			return nil, taskID, fmt.Errorf("starting the next task of context %s: %w", row.id, startErr)
		}
		taskID = bootstrap.TaskID
	} else if row, err = ss.recordInput(ctx, row, msg); err != nil {
		// The request answers with the error, since the row doesn't hold the message for certain.
		return nil, taskID, fmt.Errorf("recording the message to context %s: %w", row.id, err)
	}
	// The first attempt asks the task store about msg, as every attempt does.
	return row, taskID, nil
}

// recordInput records msg, a client's follow-up message to the current task of row, in the row before the task store is asked about it, and returns the row read back once it holds msg.
// The row is read back whatever the write's error, which settles a write whose outcome was unknown.
func (ss *SessionsManager) recordInput(ctx context.Context, row *sessionRow, msg *a2a.Message) (*sessionRow, error) {
	// A session pauses only at its first agent, so a follow-up goes to it, as the task's first message does.
	message := &hop.Envelope{From: relay.CheckpointdIdentity, To: row.ownerAgent, StepID: uuid.NewString(), TaskID: a2a.TaskID(row.taskID), Data: hop.Data{Message: msg, Type: hop.DataTypeMessage}}
	writeErr := ss.store.RecordMessage(ctx, row.id, message)
	reread, err := ss.claimedRow(ctx, row.id)
	switch {
	case errors.Is(err, errDraining):
		// The write may have taken effect, so the restart may deliver the message.
		return row, errMaybeRecorded
	case err != nil:
		return row, err
	case reread.message == nil || reread.message.StepID != message.StepID:
		// The row never took the message, so nothing is durable.
		return row, errors.Join(writeErr, errors.New("the message was not recorded"))
	}
	return reread, nil
}

// retry runs f until it succeeds, waiting with backoff after each error, and reports false once the process drains or ctx ends first.
func (ss *SessionsManager) retry(ctx context.Context, f func() error) bool {
	var b utils.Backoff
	for {
		err := f()
		if err == nil {
			return true
		}
		delay := b.Next(err)
		utils.Infof("retrying in %s: %v", delay, err)
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ss.drain:
			t.Stop()
			return false
		case <-ctx.Done():
			t.Stop()
			return false
		}
	}
}

// settledRow reads session id's row, or nil once it no longer exists, retrying until the read succeeds, and reports false once the process drains first.
// It settles a write whose error left its outcome unknown, since the row shows whether the write took effect.
func (ss *SessionsManager) settledRow(ctx context.Context, id string) (*sessionRow, bool) {
	var row *sessionRow
	settled := ss.retry(ctx, func() error {
		var err error
		row, err = ss.store.GetSession(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			row, err = nil, nil
		}
		return err
	})
	return row, settled
}

// ownedBy reports whether row names this process as its session's owner.
func (ss *SessionsManager) ownedBy(row *sessionRow) bool {
	return row != nil && row.ownerPod == ss.podName && row.ownerUID == ss.podUID
}

// claimedRow reads the row of session id, which this process just claimed, retrying until it can be read, and fails once the row is gone or the process drains.
func (ss *SessionsManager) claimedRow(ctx context.Context, id string) (*sessionRow, error) {
	row, settled := ss.settledRow(ctx, id)
	if !settled {
		return nil, errDraining
	}
	if row == nil {
		return nil, fmt.Errorf("session %s: %w", id, errGone)
	}
	return row, nil
}

// cancelRunning cancels the running attempt of this process's holder of session id, if there is one.
// The caller records why first, since the holder resumes the session after the attempt ends.
func (ss *SessionsManager) cancelRunning(id string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if cancel := ss.active[id]; cancel != nil {
		cancel()
	}
}

// errNoAnswer means the holder stopped before any attempt returned, such as when the process drains, so the request has no answer.
var errNoAnswer = errors.New("the session stopped before its agent answered")

// errAlreadyDriven means this process drives the session already, so it claims nothing.
var errAlreadyDriven = errors.New("this process already drives the session")

// task returns the row of agent's task taskID and the row of its session, or a2a.ErrTaskNotFound.
// The rows decide whether the task ended, which the log decided first, since every release of a session follows the sync that records the log's end.
func (b backend) task(ctx context.Context, taskID a2a.TaskID, agent string) (sessionTask, *sessionRow, error) {
	t, err := b.store.SessionTask(ctx, taskID)
	if err != nil {
		return sessionTask{}, nil, err
	}
	sess, err := b.store.GetSession(ctx, t.sessionID)
	if errors.Is(err, sql.ErrNoRows) {
		return sessionTask{}, nil, a2a.ErrTaskNotFound
	}
	if err != nil {
		return sessionTask{}, nil, fmt.Errorf("loading session %s: %w", t.sessionID, err)
	}
	if sess.ownerAgent != agent {
		return sessionTask{}, nil, a2a.ErrTaskNotFound
	}
	return t, sess, nil
}

// terminated reports whether session sessionID finished its teardown.
func (ss *SessionsManager) terminated(ctx context.Context, sessionID string) (bool, error) {
	row, err := ss.store.GetSession(ctx, sessionID)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("checking session %s: %w", sessionID, err)
	}
	return row.state == sessionStateTerminated, nil
}

// endPublished reports whether the task store took the end of session sessionID's task taskID, which a relay loop publishes right after it records the end.
func (ss *SessionsManager) endPublished(ctx context.Context, taskID a2a.TaskID) (bool, error) {
	row, err := ss.store.SessionTask(ctx, taskID)
	if err != nil {
		return false, err
	}
	return row.endPublished, nil
}

// answer returns the answer to a client's message to task taskID of session sessionID, whose holder answered with reply, which relay.Run returned.
// Run returns a plain message only when it ends an exchange that never had a task, which a2a answers with the message, and every other answer is the task.
// The holder synced the task store before it let the session go, so the store holds the task the session's tables and log record.
// A request that returned immediately is answered with the task the store accepted, as a2a-go answers with its submitted task.
func (ss *SessionsManager) answer(ctx context.Context, sessionID string, taskID a2a.TaskID, reply *hop.Envelope, agent string, tasks Recorder, immediate bool) (a2a.SendMessageResult, error) {
	if !immediate && reply != nil && reply.Data.Type == hop.DataTypeMessage {
		if reply.Data.Message == nil {
			return nil, a2a.ErrInvalidAgentResponse
		}
		return reply.Data.Message, nil
	}
	return tasks.Task(ctx, sessionID, agent, taskID)
}

// syncTasks brings the task store up to date with the session's events, which is the only way a stopping status reaches the store.
// The event log is the only record of a status, so a crash at any point just leaves events the store is not up to date with, and the next call publishes from them.
// Only the current task can have a status to publish, since a next task starts only from a released session, which is up to date.
// A waiting status is published only while its reply is the session's last hop, since a newer input runs the task again.
// It reports whether the store is up to date, since a status the store could not take yet is retried later.
func syncTasks(ctx context.Context, b backend, tasks Recorder, row *sessionRow) (bool, error) {
	sess, err := b.store.GetSession(ctx, row.id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, errGone
	}
	if err != nil {
		return false, fmt.Errorf("loading session %s: %w", row.id, err)
	}
	taskID := a2a.TaskID(row.taskID)
	taskRow, err := b.store.SessionTask(ctx, taskID)
	if err != nil {
		return false, err
	}
	// The status decided on and published is the one read of the log derives, and its step is read before the events, so a later event is never counted as published.
	status, step, err := b.relayer.TaskStatus(ctx, sess.relaySession(), taskID)
	if err != nil {
		return false, err
	}
	status = withTableEnds(status, taskRow, sess, taskID)
	// A TERMINATING session ends its task without an event of its own, and so does the store's refusal of a first message.
	if step <= sess.publishedStep && sess.state == sessionStateRunning && !(taskRow.ended && !taskRow.endPublished) {
		return true, nil
	}
	state, isTask := status.State(), status.Phase == relay.PhaseTask
	input := status.Input
	// The log's end is recorded before anything publishes it, so the end gates cancellations whether or not the store takes it.
	if !taskRow.ended && ((isTask && state.Terminal()) || status.Phase == relay.PhaseMessage) {
		// A task whose first agent answered with a plain message holds no status, so its end has no state.
		var endState a2a.TaskState
		if isTask {
			endState = state
		}
		if err := b.store.MarkEnded(ctx, taskID, endState); err != nil {
			return false, err
		}
	}
	var ended a2a.TaskID
	switch {
	case taskRow.endPublished:
		// An end the store took needs no second publish.
	case isTask && state.Terminal():
		if !publishStatus(ctx, tasks, row, input, status.Update, status.Artifacts) {
			return false, nil
		}
		ended = taskID
	case isTask && relay.Stopping(state):
		// settle syncs only after the first agent's answer to the caller ended the relay loop, so a waiting status is never stale.
		if !publishStatus(ctx, tasks, row, input, status.Update, status.Artifacts) {
			return false, nil
		}
	case status.Phase == relay.PhaseMessage:
		// A first agent that answered with a message ended its task without a status, so the task is withdrawn from the store.
		if !publishStatus(ctx, tasks, row, input, nil, nil) {
			return false, nil
		}
		ended = taskID
	}
	if err := b.store.MarkSynced(ctx, row.id, step, ended); err != nil {
		return false, err
	}
	return true, nil
}

// publishStatus publishes update, the stopping status of the session's current task, once, or withdraws the task when update is nil.
// It reports whether the status needs no further publish.
func publishStatus(ctx context.Context, tasks Recorder, row *sessionRow, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) bool {
	var err error
	switch {
	case update == nil:
		err = tasks.Withdraw(ctx, row.id, row.ownerAgent, input, row.taskID)
	case update.Status.State == a2a.TaskStateRejected:
		// The store itself refused this task, so it holds nothing to change.
	default:
		if update.Status.State == a2a.TaskStateCanceled {
			// A cancellation answers no send, so it carries no input.
			input = nil
		}
		err = tasks.Publish(ctx, row.id, row.ownerAgent, input, update, artifacts)
	}
	if err != nil && !errors.Is(err, errPublishRejected) {
		utils.Infof("session %s: publishing task %s failed, so it is published again later: %v", row.id, row.taskID, err)
		return false
	}
	if err != nil {
		utils.Infof("session %s: the task store rejected task %s for good, so it keeps what it holds: %v", row.id, row.taskID, err)
	}
	return true
}

// taskEnded reports whether row's first agent is between turns with the session's current task ended.
func taskEnded(ctx context.Context, b backend, row *sessionRow) (bool, error) {
	// The claimed session was released after its holder synced the log's end, which also covers a first agent that answered with a plain message.
	t, err := b.store.SessionTask(ctx, a2a.TaskID(row.taskID))
	if err != nil {
		return false, fmt.Errorf("reading the current task: %w", err)
	}
	return t.ended, nil
}

// newBootstrap wraps msg as the first message of a task of agent.
func newBootstrap(agent string, msg *a2a.Message) *hop.Envelope {
	return &hop.Envelope{From: relay.CheckpointdIdentity, To: agent, StepID: uuid.NewString(), Data: hop.Data{Message: msg, Type: hop.DataTypeMessage}}
}

// cancelPollInterval is how often CancelTask reads the task again while it waits for the task to end, since the replica that ends it may be another one.
const cancelPollInterval = 100 * time.Millisecond

// cancelAnswer returns nil for a task that ended canceled, and the error that answers CancelTask for a task that ended otherwise.
// A task whose first agent answered with a plain message holds no status, so it is not found, as a2a-go finds no task for such an answer.
func cancelAnswer(taskID a2a.TaskID, state a2a.TaskState) error {
	switch state {
	case a2a.TaskStateCanceled:
		return nil
	case "":
		return a2a.ErrTaskNotFound
	}
	return fmt.Errorf("task %s ended %s: %w", taskID, state, a2a.ErrTaskNotCancelable)
}

// errGone is isSessionAlive's error that the session no longer exists, which ends the attempts.
var errGone = errors.New("session no longer exists")

// errTerminating is isSessionAlive's error that the session is marked TERMINATING, which the relay returns as it is so the attempt settles the session.
var errTerminating = errors.New("session marked terminating")

// isSessionAlive returns nil while the session's relay loop may go on, and otherwise the request that stops it: errTerminating when the session is marked so, relay.ErrTaskCanceled when its current task has a cancellation to serve, or errGone when its row is gone.
// attempts hands it to the relay as its alive check, which the relay calls before every hop and once after the last.
func isSessionAlive(ctx context.Context, b backend, row *sessionRow) error {
	sess, err := b.store.GetSession(ctx, row.id)
	if errors.Is(err, sql.ErrNoRows) {
		return errGone
	}
	if err != nil {
		return fmt.Errorf("checking session state: %w", err)
	}
	if sess.state == sessionStateTerminating {
		return errTerminating
	}
	t, err := b.store.SessionTask(ctx, a2a.TaskID(sess.taskID))
	if err != nil {
		return fmt.Errorf("checking the current task of session %s: %w", row.id, err)
	}
	if t.cancelRequested && !t.ended {
		return relay.ErrTaskCanceled
	}
	return nil
}

// acceptInput asks the task store about the message of row, a client's message to row's current task, records the answer in the row before anything acts on it, and reports whether the store accepted it.
// The store's refusal ends the task when the message is its first, and drops the message otherwise, and any other error leaves it to be asked about again.
func acceptInput(ctx context.Context, b backend, tasks Recorder, row *sessionRow) (bool, error) {
	t, err := b.store.SessionTask(ctx, a2a.TaskID(row.taskID))
	if err != nil {
		return false, err
	}
	if t.ended {
		// An ended task takes no more input, so the message is never delivered and nothing is asked.
		return true, nil
	}
	// A follow-up goes to a task its first agent replied with, so the store holds the task under the agent's ID.
	var taskID string
	if row.followUp {
		taskID = row.taskID
	}
	accepted, err := tasks.Accept(ctx, row.id, row.ownerAgent, row.message.Data.Message, taskID, row.taskID)
	switch {
	case err != nil:
		return false, err
	case accepted:
		return true, b.store.Admit(ctx, row.id, admissionAccepted, "")
	case !row.followUp:
		// The message is the task's first, so the refusal ends the task.
		if err := b.store.Admit(ctx, row.id, admissionRefused, a2a.TaskID(row.taskID)); err != nil {
			return false, fmt.Errorf("recording the task store's refusal: %w", err)
		}
		return false, nil
	default:
		if err := b.store.Admit(ctx, row.id, admissionRefused, ""); err != nil {
			return false, fmt.Errorf("recording the task store's refusal: %w", err)
		}
		return false, nil
	}
}
