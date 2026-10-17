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

package session

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/google/uuid"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay/relaytest"
	"github.com/ktock/checkpointd/internal/controller"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
	"github.com/ktock/checkpointd/internal/kagent"
	"github.com/ktock/checkpointd/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"modernc.org/sqlite"
)

// fakePodExistenceChecker is podExistenceChecker's test double. alive is
// keyed by "podName/uid" -> true for a live (non-Failed, exact-uid) pod,
// absent means not alive. errs, when set for a pod name, makes PodExists
// return that error instead -- for testing the fail-closed path. forbid,
// when set for a "podName/uid" key, fails the test if PodExists is ever
// called for it, so a test can prove salvage skipped it
// locally (e.g. its own incarnation) without ever reaching the Pod lookup.
// before, when set, runs immediately before PodExists returns, letting a
// test inject a concurrent write (e.g. a same-named replacement's own
// self-recovery claim) between the liveness check and the caller's later
// re-selection of that owner's sessions.
type fakePodExistenceChecker struct {
	mu     sync.Mutex
	alive  map[string]bool
	errs   map[string]error
	forbid map[string]bool
	before func(namespace, podName, uid string)
	t      *testing.T
}

func (f *fakePodExistenceChecker) PodExists(ctx context.Context, namespace, podName, uid string) (bool, error) {
	key := podName + "/" + uid
	f.mu.Lock()
	forbidden := f.forbid != nil && f.forbid[key]
	f.mu.Unlock()
	if forbidden {
		f.t.Errorf("PodExists unexpectedly called for %q -- caller should have skipped it locally", key)
	}
	if err, ok := f.errs[podName]; ok {
		return false, err
	}
	if f.before != nil {
		f.before(namespace, podName, uid)
	}
	return f.alive[key], nil
}

// TestSweepOrphanedSessions_ClaimsDeadOwner confirms a session owned by an
// incarnation that's no longer alive is claimed and resumed.
func TestSweepOrphanedSessions_ClaimsDeadOwner(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "checkpointd-server-1", "old-uid", bootstrap)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	checker := &fakePodExistenceChecker{alive: map[string]bool{}, t: t}
	claimed, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "this-uid").Salvage(ctx, &recordingRecorder{}, checker, "ns")
	if err != nil {
		t.Fatalf("salvage: %v", err)
	}
	if claimed != 1 {
		t.Fatalf("salvage claimed = %d, want 1", claimed)
	}
	pollTaskState(t, store, el, s.id, a2a.TaskStateCompleted)
}

// TestSweepOrphanedSessions_SkipsAliveOwner confirms a session owned by an
// incarnation that's currently alive is left untouched.
func TestSweepOrphanedSessions_SkipsAliveOwner(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Fatal("agent must not be invoked -- the session's owner pod is still alive")
		return nil, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "checkpointd-server-1", "live-uid", bootstrap)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	checker := &fakePodExistenceChecker{alive: map[string]bool{"checkpointd-server-1/live-uid": true}, t: t}
	claimed, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "this-uid").Salvage(ctx, &recordingRecorder{}, checker, "ns")
	if err != nil {
		t.Fatalf("salvage: %v", err)
	}
	if claimed != 0 {
		t.Fatalf("salvage claimed = %d, want 0", claimed)
	}
	row, err := store.GetSession(ctx, s.id)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "checkpointd-server-1" || row.ownerUID != "live-uid" {
		t.Errorf("GetSession after sweep = (%q, %q), want unchanged (%q, %q)", row.ownerPod, row.ownerUID, "checkpointd-server-1", "live-uid")
	}
}

// TestSweepOrphanedSessions_FailsClosedOnCheckerError confirms a PodExists
// error (ambiguous/transient) must never be treated as "not alive" -- the
// correctness-critical case this whole design depends on.
func TestSweepOrphanedSessions_FailsClosedOnCheckerError(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Fatal("agent must not be invoked -- a checker error must never be treated as an orphan")
		return nil, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "checkpointd-server-1", "flaky-uid", bootstrap)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	checker := &fakePodExistenceChecker{
		alive: map[string]bool{},
		errs:  map[string]error{"checkpointd-server-1": errors.New("timeout talking to the Kubernetes API")},
		t:     t,
	}
	claimed, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "this-uid").Salvage(ctx, &recordingRecorder{}, checker, "ns")
	if err != nil {
		t.Fatalf("salvage: %v", err)
	}
	if claimed != 0 {
		t.Fatalf("salvage claimed = %d, want 0 (checker error must be skipped, not treated as orphaned)", claimed)
	}
	row, err := store.GetSession(ctx, s.id)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "checkpointd-server-1" || row.ownerUID != "flaky-uid" {
		t.Errorf("GetSession after a checker error = (%q, %q), want untouched (%q, %q)", row.ownerPod, row.ownerUID, "checkpointd-server-1", "flaky-uid")
	}
}

// TestSweepOrphanedSessions_SkipsOwnIncarnation confirms a session owned by
// (thisPod, thisUID) itself is recognized locally and never even triggers a
// Pod lookup for it.
func TestSweepOrphanedSessions_SkipsOwnIncarnation(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Fatal("agent must not be invoked -- the session is already actively owned, not orphaned")
		return nil, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	if _, err := newServerSession(ctx, store, el, "a", "checkpointd-server-0", "this-uid", bootstrap); err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	checker := &fakePodExistenceChecker{
		alive:  map[string]bool{},
		forbid: map[string]bool{"checkpointd-server-0/this-uid": true},
		t:      t,
	}
	claimed, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "this-uid").Salvage(ctx, &recordingRecorder{}, checker, "ns")
	if err != nil {
		t.Fatalf("salvage: %v", err)
	}
	if claimed != 0 {
		t.Fatalf("salvage claimed = %d, want 0 (already its own session)", claimed)
	}
}

// TestSweepOrphanedSessions_DoesNotHijackReplacementIncarnation is the
// regression test for the race a same-named replacement pod can create: the
// sweep confirms (podName, oldUID) is dead, but before it gets around to
// re-selecting that incarnation's own sessions, a fresh, live replacement
// under the same podName (but a new uid) races in and legitimately claims
// the very session the sweep was about to examine (this is exactly what a
// scaled-in-then-scaled-back-out StatefulSet ordinal, or any other
// same-name pod replacement, can do concurrently with a sweep). The sweep
// must come away empty-handed, leaving the replacement's own fresh claim
// alone -- not steal it merely because the podName briefly looked stale.
func TestSweepOrphanedSessions_DoesNotHijackReplacementIncarnation(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "checkpointd-server-1", "old-uid", bootstrap)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	checker := &fakePodExistenceChecker{
		alive: map[string]bool{},
		// Simulates a fresh checkpointd-server-1 incarnation winning its own
		// self-recovery claim (see resume) in the window
		// between this sweep confirming old-uid is dead and it re-selecting
		// old-uid's own sessions.
		before: func(namespace, podName, uid string) {
			if podName != "checkpointd-server-1" || uid != "old-uid" {
				return
			}
			ok, err := store.ClaimOrphanedSession(ctx, s.id, "checkpointd-server-1", "new-uid", "old-uid")
			if err != nil {
				t.Fatalf("simulated replacement claim: %v", err)
			}
			if !ok {
				t.Fatalf("simulated replacement claim didn't affect any row")
			}
		},
		t: t,
	}
	claimed, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "this-uid").Salvage(ctx, &recordingRecorder{}, checker, "ns")
	if err != nil {
		t.Fatalf("salvage: %v", err)
	}
	if claimed != 0 {
		t.Fatalf("salvage claimed = %d, want 0 -- must not hijack the replacement's own fresh claim", claimed)
	}
	row, err := store.GetSession(ctx, s.id)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "checkpointd-server-1" || row.ownerUID != "new-uid" {
		t.Errorf("GetSession after sweep = (%q, %q), want left with the replacement's own claim (%q, %q)", row.ownerPod, row.ownerUID, "checkpointd-server-1", "new-uid")
	}
}

// TestSweepOrphanedSessions_RacingSweepsOnlyOneClaims confirms two
// concurrent sweeps (simulating two instances) against the same orphaned
// session only let one of them claim and resume it.
func TestSweepOrphanedSessions_RacingSweepsOnlyOneClaims(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "checkpointd-server-1", "dead-uid", bootstrap)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	checker := &fakePodExistenceChecker{alive: map[string]bool{}, t: t}
	var wg sync.WaitGroup
	results := make(chan int, 2)
	// Two replicas, each with its own sessions, sweep at once.
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "uid-x").Salvage(ctx, &recordingRecorder{}, checker, "ns")
			if err != nil {
				t.Errorf("salvage: %v", err)
				return
			}
			results <- n
		}()
	}
	wg.Wait()
	close(results)

	for range results {
	}
	pollTaskState(t, store, el, s.id, a2a.TaskStateCompleted)
	// Both sweeps start a holder, and only the one whose claim took effect runs the agent.
	pollOwnerPod(t, store, s.id, "")
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Errorf("agent ran %d times, want once by the one holder whose claim took effect", calls)
	}
}

// pollTaskState polls sessionID's own task until it reaches want or a
// deadline passes, using the session's already-known bootstrap agent to
// resolve its task id -- reuses pollTaskIDForSession/pollTask via a plain
// GetSession-based store poll, since a salvage-resumed session has no
// serverRequestHandler of its own driving assertions.
func pollTaskState(t *testing.T, store *sqlSessionStore, el eventlog.EventLog, sessionID string, want a2a.TaskState) {
	t.Helper()
	taskID := pollTaskIDForSession(t, store, el, sessionID)
	// The session stays for the context's next task, so its relay loop releasing it marks the task's end.
	pollOwnerPod(t, store, sessionID, "")
	stored, err := derivedState(context.Background(), store, el, taskID, "a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if stored != want {
		t.Errorf("task %s state = %q, want %q", taskID, stored, want)
	}
}

// TestSweepOrphanedSessions_FinishesDeadOwnersTermination confirms a dead owner's TERMINATING session is torn down without relaying anything.
func TestSweepOrphanedSessions_FinishesDeadOwnersTermination(t *testing.T) {
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		t.Error("the agent must not run for a session being torn down")
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	s, err := newServerSession(ctx, store, el, "a", "checkpointd-server-1", "old-uid", relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkTerminating(ctx, s.id); err != nil {
		t.Fatal(err)
	}
	checker := &fakePodExistenceChecker{alive: map[string]bool{}, t: t}
	if n, err := newTestSessions(t, c, el, store, "checkpointd-server-0", "this-uid").Salvage(ctx, &recordingRecorder{}, checker, "ns"); err != nil || n != 1 {
		t.Fatalf("salvage = %d, %v, want 1 session", n, err)
	}
	pollSessionState(t, store, s.id, sessionStateTerminated)
	pollOwnerPod(t, store, s.id, "")
}

// countConversationLogRows returns how many conversation_log rows carry
// sessionID -- a direct, table-level check independent of what GetTask
// reports. Takes the session id, not the task id, since conversation_log is
// keyed by session_id and a sweep may have already deleted the row a task
// id would otherwise resolve through.
func countConversationLogRows(t *testing.T, db *sql.DB, sessionID string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM conversation_log WHERE session_id = $1", sessionID).Scan(&n); err != nil {
		t.Fatalf("counting conversation_log rows for session %s: %v", sessionID, err)
	}
	return n
}

// ownedRecorder is a task store checkpointd owns, which serves a task as store's sessions derive it and remembers each published task's session and which sessions it deleted.
type ownedRecorder struct {
	recordingRecorder
	mu       sync.Mutex
	sessions map[a2a.TaskID]string
	deleted  map[string]bool
}

func newOwnedRecorder() *ownedRecorder {
	return &ownedRecorder{sessions: map[a2a.TaskID]string{}, deleted: map[string]bool{}}
}

func (r *ownedRecorder) Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error {
	r.mu.Lock()
	r.sessions[update.TaskID] = sessionID
	r.mu.Unlock()
	return r.recordingRecorder.Publish(ctx, sessionID, agent, input, update, artifacts)
}

func (r *ownedRecorder) Get(ctx context.Context, taskID a2a.TaskID, agent string, _ *int) (*a2a.Task, error) {
	return r.Task(ctx, "", agent, taskID)
}

func (r *ownedRecorder) List(context.Context, string, *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}

func (r *ownedRecorder) DeleteSession(_ context.Context, sessionID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleted[sessionID] = true
	return nil
}

// holds reports whether the store holds task taskID, which it does once published until its session is deleted.
func (r *ownedRecorder) holds(taskID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	sessionID, ok := r.sessions[a2a.TaskID(taskID)]
	return ok && !r.deleted[sessionID]
}

// checkpointdSessionRowExists reports whether sessionID's checkpointd_sessions
// row -- which carries that session's bootstrap message directly -- still
// exists. A sweep leaving it behind would leak that message forever.
func checkpointdSessionRowExists(t *testing.T, db *sql.DB, sessionID string) bool {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM checkpointd_sessions WHERE id = $1", sessionID).Scan(&n); err != nil {
		t.Fatalf("counting checkpointd_sessions rows for %s: %v", sessionID, err)
	}
	return n > 0
}

// backdateLastUpdated rewrites sessionID's last_updated column directly, so
// tests can simulate an old session without actually sleeping.
func backdateLastUpdated(t *testing.T, db *sql.DB, sessionID string, when time.Time) {
	t.Helper()
	if _, err := db.Exec("UPDATE checkpointd_sessions SET last_updated = $1 WHERE id = $2", when.UnixNano(), sessionID); err != nil {
		t.Fatalf("backdating last_updated for session %s: %v", sessionID, err)
	}
}

// TestSweepExpiredSessions_DeletesOnlyExpiredTerminatedSessions confirms a
// sweep deletes exactly the sessions both TERMINATED and older than its
// cutoff -- an old-but-RUNNING session and a TERMINATED-but-recent session
// must both survive with their history fully intact.
func TestSweepExpiredSessions_DeletesOnlyExpiredTerminatedSessions(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		text := relaytest.TextOf(relaytest.InMessage(in))
		if text == "seed-paused" {
			reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting")
			return reply, nil
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+text)
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	db, _, ok := eventlog.SQLDB(el)
	if !ok {
		t.Fatal("eventlog.SQLDB: not a SQL-backed EventLog")
	}

	owned := newOwnedRecorder()
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: owned}

	send := func(text string) (a2a.TaskID, string) {
		t.Helper()
		res, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{
			Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text)),
		})
		if err != nil {
			t.Fatalf("SendMessage(%q): %v", text, err)
		}
		task := res.(*a2a.Task)
		sessionID := task.ContextID
		return task.ID, sessionID
	}

	oldExpiredID, oldExpiredSessionID := send("seed-old-expired")
	pollTask(t, h, oldExpiredID, a2a.TaskStateCompleted)

	recentID, recentSessionID := send("seed-recent")
	pollTask(t, h, recentID, a2a.TaskStateCompleted)

	oldPausedID, oldPausedSessionID := send("seed-paused")
	pollTask(t, h, oldPausedID, a2a.TaskStateInputRequired)

	// The context retention ends both completed sessions, and the paused session stays for its answer.
	if n, err := newIdleRetention(h).collect(context.Background(), time.Now()); err != nil || n != 2 {
		t.Fatalf("idle retention ended %d session(s) (%v), want the 2 completed ones", n, err)
	}

	// Both "old" sessions are backdated 10 days; the cutoff below is 5 days.
	// oldPausedSessionID stays ineligible regardless of age, since
	// InputRequired keeps its session RUNNING, not TERMINATED.
	now := time.Now()
	backdateLastUpdated(t, db, oldExpiredSessionID, now.Add(-10*24*time.Hour))
	backdateLastUpdated(t, db, oldPausedSessionID, now.Add(-10*24*time.Hour))

	deleted, err := deleteExpired(context.Background(), newTestSessions(t, nil, nil, store, "", ""), h.tasks(), now.Add(-5*24*time.Hour))
	if err != nil {
		t.Fatalf("deleteExpired: %v", err)
	}
	if deleted != 1 {
		t.Errorf("deleteExpired deleted %d session(s), want 1", deleted)
	}

	// The expired, terminal task is fully gone from all three tables.
	if owned.holds(string(oldExpiredID)) {
		t.Error("task store's task the expired task still exists")
	}
	if n := countConversationLogRows(t, db, oldExpiredSessionID); n != 0 {
		t.Errorf("conversation_log rows for the expired task = %d, want 0", n)
	}
	if checkpointdSessionRowExists(t, db, oldExpiredSessionID) {
		t.Error("checkpointd_sessions row for the expired task still exists (its own bootstrap message just leaked)")
	}
	if _, err := storedTask(context.Background(), h, oldExpiredID); err == nil {
		t.Error("GetTask for the expired, swept task: got nil error, want a2a.ErrTaskNotFound")
	}

	// The recent (not-yet-expired) terminal task survives, history intact.
	if !owned.holds(string(recentID)) {
		t.Error("task store's task the recent task was deleted, want it kept")
	}
	if n := countConversationLogRows(t, db, recentSessionID); n == 0 {
		t.Error("conversation_log rows for the recent task were deleted, want them kept")
	}
	recentTask, err := storedTask(context.Background(), h, recentID)
	if err != nil {
		t.Fatalf("GetTask for the recent task: %v", err)
	}
	// Status.Message, not History: a single-turn task's current status
	// message is never duplicated as History's last entry too.
	if got, want := relaytest.TextOf(recentTask.Status.Message), "done:seed-recent"; got != want {
		t.Errorf("recent task's final reply = %q, want %q (history survived intact)", got, want)
	}

	// The old-but-never-terminal task also survives, regardless of age.
	if !owned.holds(string(oldPausedID)) {
		t.Error("task store's task the old-but-paused task was deleted, want it kept (never terminal)")
	}
	if n := countConversationLogRows(t, db, oldPausedSessionID); n == 0 {
		t.Error("conversation_log rows for the old-but-paused task were deleted, want them kept")
	}
}

// TestSweepExpiredSessions_SkipsActiveSession confirms a candidate row that matches the sweep query but has a holder in this process is skipped rather than deleted.
func TestSweepExpiredSessions_SkipsActiveSession(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+relaytest.TextOf(relaytest.InMessage(in)))
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	db, _, ok := eventlog.SQLDB(el)
	if !ok {
		t.Fatal("eventlog.SQLDB: not a SQL-backed EventLog")
	}

	owned := newOwnedRecorder()
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: owned}

	res, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed")),
	})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task := res.(*a2a.Task)
	taskID := task.ID
	sessionID := task.ContextID
	pollTask(t, h, taskID, a2a.TaskStateCompleted)

	now := time.Now()
	backdateLastUpdated(t, db, sessionID, now.Add(-10*24*time.Hour))

	// Another holder of the retention's process is marked as holding the session, which the retention leaves alone.
	retention := newTestSessions(t, nil, nil, store, "", "")
	release, ok := occupy(retention, sessionID)
	if !ok {
		t.Fatal("occupying the session failed")
	}
	defer release()

	deleted, err := deleteExpired(context.Background(), retention, h.tasks(), now.Add(-5*24*time.Hour))
	if err != nil {
		t.Fatalf("deleteExpired: %v", err)
	}
	if deleted != 0 {
		t.Errorf("deleteExpired deleted %d session(s), want 0 (session is marked active)", deleted)
	}
	if !owned.holds(string(taskID)) {
		t.Error("task store's task the active session's task was deleted, want it kept")
	}
}

// TestIdleRetention_EndsSessionAfterLastTask confirms a context's session stays until its last task ended longer ago than the period, and then ends with its actors.
func TestIdleRetention_EndsSessionAfterLastTask(t *testing.T) {
	a := echoAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	if _, err := sendInContext(t, h, "one"); err != nil {
		t.Fatal(err)
	}

	if n, err := newIdleRetention(h).collect(ctx, time.Now().Add(-time.Hour)); err != nil || n != 0 {
		t.Fatalf("retention ended %d session(s) (%v) before the period passed, want none", n, err)
	}
	if n, err := newIdleRetention(h).collect(ctx, time.Now()); err != nil || n != 1 {
		t.Fatalf("retention ended %d session(s) (%v) after the period passed, want 1", n, err)
	}
	pollSessionState(t, h.sessions.store, "ctx-1", sessionStateTerminated)
	pollOwnerPod(t, h.sessions.store, "ctx-1", "")
	if want := []string{relay.ActorID("ctx-1", "a")}; !slices.Equal(a.Deleted, want) {
		t.Errorf("deleted actors %v, want the session's actor %v", a.Deleted, want)
	}
	if _, err := sendInContext(t, h, "two"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Errorf("a task of the ended context: err = %v, want a2a.ErrUnsupportedOperation", err)
	}
	// A message that checked the context before it ended finds it ended once it claims the session.
	late := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("late"))
	if _, err := h.sessions.Deliver(ctx, "ctx-1", h.agent, "", late, false, h.tasks()); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Errorf("a message claiming the ended session: err = %v, want a2a.ErrUnsupportedOperation", err)
	}
	if len(a.Starts) != 1 {
		t.Errorf("agent started %d times, want only the context's first task", len(a.Starts))
	}
}

// TestIdleRetention_KeepsWaitingTask confirms a task waiting for input keeps its session, since the task has not ended.
func TestIdleRetention_KeepsWaitingTask(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := newIdleRetention(h).collect(context.Background(), time.Now()); err != nil || n != 0 {
		t.Fatalf("retention ended %d session(s) (%v) of a task waiting for input, want none", n, err)
	}
	row := pollOwnerPod(t, h.sessions.store, "ctx-1", "")
	if row.state != sessionStateRunning {
		t.Errorf("session state = %q, want %q", row.state, sessionStateRunning)
	}
	if _, err := h.continueTaskInContext(t, waiting.ID, "answer"); err != nil {
		t.Errorf("answering the task after retention kept it: %v", err)
	}
}

// TestIdleRetention_EndsMessageOnlyContext confirms a context whose first agent answered with a message ends too, although its task has no status.
func TestIdleRetention_EndsMessageOnlyContext(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "a", "", "done"), nil
	}}
	h := newTestHandler(t, map[string]harness.Harness{"a": a})
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	msg.ContextID = "ctx-1"
	if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg}); err != nil {
		t.Fatal(err)
	}
	if n, err := newIdleRetention(h).collect(context.Background(), time.Now()); err != nil || n != 1 {
		t.Fatalf("retention ended %d session(s) (%v), want 1", n, err)
	}
	pollSessionState(t, h.sessions.store, "ctx-1", sessionStateTerminated)
}

// TestIdleRetention_SkipsDrivenSession confirms a session another holder owns is never ended, including by a single replica, which owns sessions under a fixed identity.
func TestIdleRetention_SkipsDrivenSession(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.sessions.podName, h.sessions.podUID = "local", "local"
	ctx := context.Background()
	if _, err := sendInContext(t, h, "one"); err != nil {
		t.Fatal(err)
	}
	if claimed, err := h.sessions.store.ClaimSession(ctx, "ctx-1", h.sessions.podName, h.sessions.podUID); err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	release, ok := occupy(h.sessions, "ctx-1")
	if !ok {
		t.Fatal("occupying an idle session failed")
	}
	if ended, err := h.endIdleSession(ctx, "ctx-1", time.Now()); err != nil || ended {
		t.Fatalf("endIdleSession of a driven session = %v, %v, want false", ended, err)
	}
	release()
	releaseRow(t, h.sessions.store, "ctx-1")
	if ended, err := h.endIdleSession(ctx, "ctx-1", time.Now()); err != nil || !ended {
		t.Fatalf("endIdleSession once nothing drives the session = %v, %v, want true", ended, err)
	}
}

// TestIdleRetention_MessageAfterCutoffKeepsSession confirms a message that reached the context after the cutoff keeps the session, although the retention listed it before.
func TestIdleRetention_MessageAfterCutoffKeepsSession(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	ctx := context.Background()
	if _, err := sendInContext(t, h, "one"); err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now()
	if ids, err := h.sessions.store.ListIdleSessions(ctx, cutoff); err != nil || !slices.Equal(ids, []string{"ctx-1"}) {
		t.Fatalf("ListIdleSessions = %v, %v, want [ctx-1]", ids, err)
	}
	if _, err := sendInContext(t, h, "two"); err != nil {
		t.Fatal(err)
	}
	if ended, err := h.endIdleSession(ctx, "ctx-1", cutoff); err != nil || ended {
		t.Fatalf("endIdleSession after the context's next task = %v, %v, want false", ended, err)
	}
	row := pollOwnerPod(t, h.sessions.store, "ctx-1", "")
	if row.state != sessionStateRunning {
		t.Errorf("session state = %q, want %q", row.state, sessionStateRunning)
	}
}

// TestResumeServerSessions_SkipsCompletedResumesInFlight confirms
// resume re-drives a session that never got a chance to run
// but doesn't re-touch one that already completed.
func TestResumeServerSessions_SkipsCompletedResumesInFlight(t *testing.T) {
	// Replicas share one task store, as they share the database.
	tasks := &recordingRecorder{}
	var completedCalls, inFlightCalls int
	completed := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		completedCalls++
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done") // a real Task: this test is about resume behavior, not isMessageOnlyTask
		return reply, nil
	}}
	inFlight := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		inFlightCalls++
		reply := relaytest.TaskReply(in, "b", "", a2a.TaskStateCompleted, "done")
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": completed, "b": inFlight})
	ctx := context.Background()

	// A task already driven to completion via direct SendMessage + poll.
	hA := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: tasks}
	resA, err := hA.SendMessage(ctx, &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))})
	if err != nil {
		t.Fatalf("SendMessage (a): %v", err)
	}
	taskA := resA.(*a2a.Task)
	pollTask(t, hA, taskA.ID, a2a.TaskStateCompleted)
	if completedCalls != 1 {
		t.Fatalf("completedCalls = %d before resume, want 1", completedCalls)
	}

	// A session recorded in the store whose goroutine never ran, simulating
	// a crash between SendMessage returning and the goroutine being
	// scheduled. No checkpointd_tasks row exists yet, so resume
	// must find it via checkpointd_sessions.
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "b", "seed")
	bootstrap.Data.Message.ContextID = "ctx-in-flight"
	inFlightSession, err := newServerSession(ctx, store, el, "b", "pod-1", "uid-1", bootstrap)
	if err != nil {
		t.Fatal(err)
	}

	if err := newTestSessions(t, c, el, store, "pod-1", "uid-1").Resume(ctx, tasks); err != nil {
		t.Fatalf("resume: %v", err)
	}

	hB := &serverRequestHandler{agent: "b", sessions: newTestSessions(t, c, el, store, "", ""), recorder: tasks}
	inFlightTaskID := pollTaskIDForSession(t, store, el, inFlightSession.id)
	pollTask(t, hB, inFlightTaskID, a2a.TaskStateCompleted)
	if inFlightCalls != 1 {
		t.Errorf("inFlightCalls = %d, want 1 (resume should have driven it)", inFlightCalls)
	}

	// Give an incorrect re-drive a moment to happen before asserting it didn't.
	time.Sleep(50 * time.Millisecond)
	if completedCalls != 1 {
		t.Errorf("completedCalls = %d after resume, want still 1 (an already-completed task should not be re-driven)", completedCalls)
	}
}

// TestResumeServerSessions_OnlyResumesOwnInstanceSessions confirms
// resume only drives sessions owned by the instance ID it's
// given, leaving a session owned by a different (live-or-restarting-
// elsewhere) instance strictly alone.
func TestResumeServerSessions_OnlyResumesOwnInstanceSessions(t *testing.T) {
	// Replicas share one task store, as they share the database.
	tasks := &recordingRecorder{}
	var callsA, callsB int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		callsA++
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		callsB++
		return relaytest.TaskReply(in, "b", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a, "b": b})
	ctx := context.Background()

	bootstrapA := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	bootstrapA.Data.Message.ContextID = "ctx-a"
	ownedByOne, err := newServerSession(ctx, store, el, "a", "pod-1", "uid-1", bootstrapA)
	if err != nil {
		t.Fatal(err)
	}

	bootstrapB := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "b", "seed")
	bootstrapB.Data.Message.ContextID = "ctx-b"
	ownedByTwo, err := newServerSession(ctx, store, el, "b", "pod-2", "uid-2", bootstrapB)
	if err != nil {
		t.Fatal(err)
	}

	if err := newTestSessions(t, c, el, store, "pod-1", "uid-1").Resume(ctx, tasks); err != nil {
		t.Fatalf("resume: %v", err)
	}

	hA := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: tasks}
	inFlightTaskID := pollTaskIDForSession(t, store, el, ownedByOne.id)
	pollTask(t, hA, inFlightTaskID, a2a.TaskStateCompleted)
	if callsA != 1 {
		t.Errorf("callsA = %d, want 1 (instance-1's own session must be resumed)", callsA)
	}

	// Give an incorrect resume of instance-2's session a moment to happen
	// before asserting it didn't.
	time.Sleep(50 * time.Millisecond)
	if callsB != 0 {
		t.Errorf("callsB = %d, want 0 (a session owned by a different instance must not be touched)", callsB)
	}
	row, err := store.GetSession(ctx, ownedByTwo.id)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-2" {
		t.Errorf("ownedByTwo's owner_pod = %q, want unchanged %q", row.ownerPod, "pod-2")
	}
	if row.state != sessionStateRunning {
		t.Errorf("ownedByTwo's state = %q, want unchanged %q", row.state, sessionStateRunning)
	}
}

// TestResumeServerSessions_SkipsWhenConcurrentlySalvaged confirms the
// outcome the restamp CAS exists to guarantee: once another instance's
// ClaimOrphanedSession has reassigned a session (simulating a concurrent
// salvage sweep that won the race), resume must never also
// spawn a local resume goroutine for that same session -- no double-drive,
// regardless of whether it's ListResumableSessions' own owner_pod filter or
// the restamp CAS itself (see TestSessionStore_ClaimOrphanedSession_FailsWhenUIDStale
// for that CAS's own direct, unit-level proof) that ends up being what
// excludes it in a given interleaving.
func TestResumeServerSessions_SkipsWhenConcurrentlySalvaged(t *testing.T) {
	var calls int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "pod-1", "old-uid", bootstrap)
	if err != nil {
		t.Fatal(err)
	}

	// Simulates another instance's salvage sweep winning the race before
	// this restart's own resume gets to restamp the row.
	claimed, err := store.ClaimOrphanedSession(ctx, s.id, "pod-2", "uid-2", "old-uid")
	if err != nil {
		t.Fatalf("ClaimOrphanedSession: %v", err)
	}
	if !claimed {
		t.Fatal("simulated concurrent salvage claim = false, want true")
	}

	if err := newTestSessions(t, c, el, store, "pod-1", "new-uid").Resume(ctx, &recordingRecorder{}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	// Give an incorrect resume a moment to happen before asserting it didn't.
	time.Sleep(50 * time.Millisecond)
	if calls != 0 {
		t.Errorf("calls = %d, want 0 (resume must not double-drive a session another instance already salvaged)", calls)
	}
	row, err := store.GetSession(ctx, s.id)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-2" || row.ownerUID != "uid-2" {
		t.Errorf("GetSession after the race = (%q, %q), want unchanged (%q, %q) -- the concurrent salvage's own claim", row.ownerPod, row.ownerUID, "pod-2", "uid-2")
	}
}

// TestResumeClaimedSession_StopsWhenSessionRowVanished confirms a holder whose session row no longer exists stops instead of retrying.
func TestResumeClaimedSession_StopsWhenSessionRowVanished(t *testing.T) {
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": echoAgent()})
	ctx := context.Background()
	s, err := newServerSession(ctx, store, el, "a", "pod-0", "uid-0", relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed"))
	if err != nil {
		t.Fatal(err)
	}
	ss := newTestSessions(t, c, el, store, "pod-0", "uid-0")
	if _, err := store.db.Exec("DELETE FROM checkpointd_sessions WHERE id = $1", s.id); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ss.drive(context.Background(), s.id, op{kind: opTakeOver, tasks: &recordingRecorder{}, ownerUID: "uid-0"})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the holder of a vanished session kept retrying")
	}
}

// TestResumeServerSessions_TerminatingSessionFinishesTerminationWithoutRelaying
// confirms a session that crashed after being durably marked TERMINATING,
// but before its actors were deleted, resumes straight into finishing that
// teardown -- it must never re-enter the relay loop and re-contact the
// agent.
func TestResumeServerSessions_TerminatingSessionFinishesTerminationWithoutRelaying(t *testing.T) {
	var calls int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		return relaytest.TaskReply(in, "a", "a", a2a.TaskStateInputRequired, "waiting"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()

	// A real actor/hop recorded, no goroutine currently active.
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "pod-1", "uid-1", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	actorID := relay.ActorID(s.id, "a")
	reply := relaytest.TaskReply(bootstrap, "a", "a", a2a.TaskStateInputRequired, "waiting")
	b, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: actorID, SessionId: s.id, Steps: []*proto.Step{relaytest.TextStep(string(b))}}); err != nil {
		t.Fatal(err)
	}
	taskID := a2a.TaskID(s.taskID)

	// Simulate the crash window directly: the session's end commits (task Canceled, session TERMINATING), but its actors are never deleted.
	if err := store.RequestCancel(ctx, taskID, s.id); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkTerminating(ctx, s.id); err != nil {
		t.Fatal(err)
	}
	pollSessionState(t, store, s.id, sessionStateTerminating)

	if err := newTestSessions(t, c, el, store, "pod-1", "uid-1").Resume(ctx, &recordingRecorder{}); err != nil {
		t.Fatalf("resume: %v", err)
	}

	pollSessionState(t, store, s.id, sessionStateTerminated)
	if calls != 0 {
		t.Errorf("harness respond called %d times during resume, want 0 (a TERMINATING session must never be relayed, only torn down)", calls)
	}
	stored, err := derivedState(ctx, store, el, taskID, "a")
	if err != nil {
		t.Fatal(err)
	}
	if stored != a2a.TaskStateCanceled {
		t.Errorf("final task state = %q, want %q (unchanged by resume)", stored, a2a.TaskStateCanceled)
	}
}

// published is one task a recordingRecorder received.
type published struct {
	id    a2a.TaskID
	state a2a.TaskState
}

// recordingRecorder is a task store that holds each task's last status and the client messages it was given, records the state of every task published to it, fails each write with err, and fails each publish with publishErr.
// Keeping a task's history is the built-in store's job, which its own tests cover.
type recordingRecorder struct {
	mu     sync.Mutex
	tasks  []published
	held   map[a2a.TaskID]*a2a.Task
	inputs map[a2a.TaskID][]*a2a.Message
	err    error
	// publishErr fails only publishes, as a task store that is down after accepting a task does.
	publishErr error
}

// setPublishErr makes every later publish fail with err, or succeed when err is nil.
func (p *recordingRecorder) setPublishErr(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishErr = err
}

// record records task id in state with input, and holds task as the task's status unless the held one ended, as a task store never changes an ended task.
func (p *recordingRecorder) record(id a2a.TaskID, state a2a.TaskState, input *a2a.Message, task *a2a.Task) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	if p.held == nil {
		p.held, p.inputs = map[a2a.TaskID]*a2a.Task{}, map[a2a.TaskID][]*a2a.Message{}
	}
	if held := p.held[id]; held == nil || !held.Status.State.Terminal() {
		next := *task
		next.ID = id
		p.held[id] = &next
	}
	if input != nil && !slices.ContainsFunc(p.inputs[id], func(m *a2a.Message) bool { return m.ID == input.ID }) {
		p.inputs[id] = append(p.inputs[id], input)
	}
	p.tasks = append(p.tasks, published{id, state})
	return nil
}

// Task returns the status the recorder holds for task taskID.
func (p *recordingRecorder) Task(_ context.Context, _, _ string, taskID a2a.TaskID) (*a2a.Task, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if task, ok := p.held[taskID]; ok {
		held := *task
		return &held, nil
	}
	return nil, a2a.ErrTaskNotFound
}

// inputTexts returns the text of every client message the recorder was given for task taskID, in order.
func (p *recordingRecorder) inputTexts(taskID a2a.TaskID) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var texts []string
	for _, m := range p.inputs[taskID] {
		texts = append(texts, relaytest.TextOf(m))
	}
	return texts
}

func (p *recordingRecorder) RecordCall(context.Context, *a2a.Message) {}

// Accept records the task as submitted until the agent has replied with taskID, as kagent.RemoteTaskStore does.
// An err of the recorder that wraps errPublishRejected is kagent's refusal, which Accept reports as false.
func (p *recordingRecorder) Accept(_ context.Context, sessionID, _ string, input *a2a.Message, taskID, assignedTaskID string) (bool, error) {
	if input == nil {
		return true, nil
	}
	id, state := a2a.TaskID(assignedTaskID), a2a.TaskStateSubmitted
	if taskID != "" {
		id, state = a2a.TaskID(taskID), a2a.TaskStateWorking
	}
	err := p.record(id, state, input, &a2a.Task{ContextID: sessionID, Status: a2a.TaskStatus{State: state}})
	if errors.Is(err, errPublishRejected) {
		return false, nil
	}
	return err == nil, err
}

// Publish rejects a canceled task that carries an input, as kagent does once that input's send settled, and otherwise fails with publishErr when set.
func (p *recordingRecorder) Publish(_ context.Context, _, _ string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error {
	if input != nil && update.Status.State == a2a.TaskStateCanceled {
		return fmt.Errorf("task %s: a cancellation answers no send", update.TaskID)
	}
	p.mu.Lock()
	publishErr := p.publishErr
	p.mu.Unlock()
	if publishErr != nil {
		return fmt.Errorf("task %s: %w", update.TaskID, publishErr)
	}
	return p.record(update.TaskID, update.Status.State, input, &a2a.Task{ContextID: update.ContextID, Status: update.Status, Artifacts: artifacts, Metadata: update.Metadata})
}

// Withdraw records the task as failed, as kagent.RemoteTaskStore does.
func (p *recordingRecorder) Withdraw(_ context.Context, sessionID, _ string, _ *a2a.Message, assignedTaskID string) error {
	return p.record(a2a.TaskID(assignedTaskID), a2a.TaskStateFailed, nil, &a2a.Task{ContextID: sessionID, Status: a2a.TaskStatus{State: a2a.TaskStateFailed}})
}

func (p *recordingRecorder) snapshot() []published {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.tasks)
}

// endIdleSession tears sessionID down as the idle retention does, and reports whether the session terminated once its holder ended, or false once ctx ended first.
func (h *serverRequestHandler) endIdleSession(ctx context.Context, sessionID string, cutoff time.Time) (bool, error) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.sessions.drive(context.Background(), sessionID, op{kind: opEndIdle, tasks: h.tasks(), cutoff: cutoff})
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return false, nil
	}
	return h.sessions.terminated(ctx, sessionID)
}

// idleRetention ends idle sessions as the server's idle retention does.
type idleRetention struct {
	h *serverRequestHandler
}

// newIdleRetention returns an idleRetention of h's sessions.
func newIdleRetention(h *serverRequestHandler) *idleRetention {
	return &idleRetention{h: h}
}

// collect ends every session that idled since before cutoff, as EndIdle does but waiting for each holder, and returns how many sessions terminated.
func (r *idleRetention) collect(ctx context.Context, cutoff time.Time) (int, error) {
	ids, err := r.h.sessions.store.ListIdleSessions(ctx, cutoff)
	if err != nil {
		return 0, err
	}
	ended := 0
	for _, id := range ids {
		r.h.sessions.drive(context.Background(), id, op{kind: opEndIdle, tasks: r.h.tasks(), cutoff: cutoff})
		if terminated, err := r.h.sessions.terminated(ctx, id); err != nil {
			return ended, err
		} else if terminated {
			ended++
		}
	}
	return ended, nil
}

// deleteExpired deletes every session that terminated before cutoff, as DeleteExpired does but waiting for each holder, and returns how many it deleted.
func deleteExpired(ctx context.Context, ss *SessionsManager, tasks Recorder, cutoff time.Time) (int, error) {
	ids, err := ss.store.ListExpiredSessions(ctx, cutoff)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, id := range ids {
		ss.drive(context.Background(), id, op{kind: opExpire, tasks: tasks, cutoff: cutoff})
		if _, err := ss.store.GetSession(ctx, id); errors.Is(err, sql.ErrNoRows) {
			deleted++
		}
	}
	return deleted, nil
}

// serverRequestHandler is a copy of the server's request handler of the same name, which tests drive the package through.
type serverRequestHandler struct {
	agent string
	// sessions is the only way h reaches a session.
	sessions *SessionsManager
	// recorder records every session's task status.
	recorder Recorder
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
func (h *serverRequestHandler) tasks() Recorder {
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
	reader, ok := h.tasks().(BuiltinTaskStore)
	if !ok {
		// An external task store such as kagent's is the one place a task is read.
		return nil, fmt.Errorf("getting a task is served by the task store: %w", a2a.ErrUnsupportedOperation)
	}
	return reader.Get(ctx, req.ID, h.agent, req.HistoryLength)
}

// logState returns the state of task taskID of h's agent as its session's log records it.
func logState(t *testing.T, h *serverRequestHandler, taskID a2a.TaskID) a2a.TaskState {
	t.Helper()
	state, _, err := logTaskState(h.sessions, context.Background(), taskID, h.agent)
	if err != nil {
		t.Fatalf("TaskState(%s): %v", taskID, err)
	}
	return state
}

// storedTask returns task taskID of h's agent as h's task store holds it, which is what a client reads.
func storedTask(ctx context.Context, h *serverRequestHandler, taskID a2a.TaskID) (*a2a.Task, error) {
	_, sessionID, err := logTaskState(h.sessions, ctx, taskID, h.agent)
	if err != nil {
		return nil, err
	}
	return h.tasks().Task(ctx, sessionID, h.agent, taskID)
}

// ListTasks implements a2asrv.RequestHandler, scoped to tasks bootstrapped
// through h.agent specifically.
func (h *serverRequestHandler) ListTasks(ctx context.Context, req *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	reader, ok := h.tasks().(BuiltinTaskStore)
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

// TestServerRequestHandler_endSession confirms ending a session cancels its waiting task and tears it down, and only asks another replica to stop a session it drives.
func TestServerRequestHandler_endSession(t *testing.T) {
	c, el, store := newTestServerController(t, map[string]harness.Harness{"ns/agent": &relaytest.FakeHarness{}})
	h := &serverRequestHandler{sessions: newTestSessions(t, c, el, store, "pod-1", "uid-1"), recorder: &recordingRecorder{}}
	ctx := context.Background()
	bootstrap := &hop.Envelope{From: relay.CheckpointdIdentity, To: "ns/agent"}

	if err := store.CreateSession(ctx, "driven", "task-driven", "ns/agent", "", "pod-0", "uid-0", bootstrap); err != nil {
		t.Fatal(err)
	}
	if ended, err := h.endSession(ctx, "driven"); err != nil || ended {
		t.Fatalf("endSession of a session another replica drives = %v, %v, want not ended", ended, err)
	}
	if sess, err := store.GetSession(ctx, "driven"); err != nil || sess.state != sessionStateTerminating {
		t.Errorf("session another replica drives after endSession = %+v, %v, want TERMINATING so that replica stops it", sess, err)
	}

	if err := store.CreateSession(ctx, "paused", "task-paused", "ns/agent", "", "", "", bootstrap); err != nil {
		t.Fatal(err)
	}
	// The agent's reply that paused the session for its caller.
	reply := relaytest.TaskReply(&hop.Envelope{TaskID: "task-paused"}, "ns/agent", relay.CheckpointdIdentity, a2a.TaskStateInputRequired, "waiting")
	if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: relay.ActorID("paused", "ns/agent"), SessionId: "paused", Steps: []*proto.Step{relaytest.TextStep(mustJSON(t, reply))}, State: proto.State_STATE_COMPLETED}); err != nil {
		t.Fatal(err)
	}
	if err := publishAsTask(ctx, &recordingRecorder{}, "paused", "ns/agent", nil, reply.Data.Task); err != nil {
		t.Fatal(err)
	}
	endAndServe(t, h.sessions, h.tasks(), "paused", func() (bool, error) { return h.endSession(ctx, "paused") })
	if sess, err := store.GetSession(ctx, "paused"); err != nil || sess.state != sessionStateTerminated {
		t.Errorf("waiting session after endSession = %+v, %v, want TERMINATED", sess, err)
	}
	if stored, err := derivedState(ctx, store, el, "task-paused", "ns/agent"); err != nil || stored != a2a.TaskStateCanceled {
		t.Errorf("waiting task after endSession = %+v, %v, want canceled", stored, err)
	}
	if ended, err := h.endSession(ctx, "paused"); err != nil || !ended {
		t.Errorf("ending an ended session = %v, %v, want ended", ended, err)
	}
}

// sendInContext sends text as a new task of context ctx-1 to h's agent.
func sendInContext(t *testing.T, h *serverRequestHandler, text string) (*a2a.Task, error) {
	t.Helper()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
	msg.ContextID = "ctx-1"
	result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
	if err != nil {
		return nil, err
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", result)
	}
	return task, nil
}

// storedInputs returns the text of every client message h's task store was given for task taskID, in order.
func storedInputs(t *testing.T, h *serverRequestHandler, taskID a2a.TaskID) []string {
	t.Helper()
	store, ok := h.recorder.(interface{ inputTexts(a2a.TaskID) []string })
	if !ok {
		t.Fatalf("task store %T records no inputs", h.recorder)
	}
	return store.inputTexts(taskID)
}

// echoAgent answers every new input with a completed task that echoes it, and asks for input when the text is "wait".
func echoAgent() *relaytest.FakeDeleterHarness {
	return &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.Cancel {
			// A cancellation of the waiting task answers as a2a-go's default AgentExecutor.Cancel does.
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, ""), nil
		}
		text := relaytest.TextOf(relaytest.InMessage(in))
		if text == "wait" {
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting"), nil
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "echo:"+text), nil
	}}}
}

// newTestHandler returns a handler of agent "a" on a fresh store, with harnesses as the agents.
func newTestHandler(t *testing.T, harnesses map[string]harness.Harness) *serverRequestHandler {
	t.Helper()
	c, el, store := newTestServerController(t, harnesses)
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-0", "uid-0"), recorder: &recordingRecorder{}}
	// The replica's salvage loop runs a pass whenever CancelTask wakes it, with the recorder the test set by then.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-h.sessions.wake:
				if _, err := h.sessions.ServeCancellations(ctx, h.tasks()); err != nil && ctx.Err() == nil {
					t.Errorf("salvage pass: %v", err)
				}
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return h
}

// cancelResult is what a CancelTask returned.
type cancelResult struct {
	task *a2a.Task
	err  error
}

// cancelInBackground runs CancelTask of task taskID on h, as a client that waits for the cancellation does.
func cancelInBackground(h *serverRequestHandler, taskID a2a.TaskID) <-chan cancelResult {
	done := make(chan cancelResult, 1)
	go func() {
		task, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID})
		done <- cancelResult{task, err}
	}()
	return done
}

// awaitCancel returns what the CancelTask behind done returned, and fails the test if it takes too long.
func awaitCancel(t *testing.T, done <-chan cancelResult) cancelResult {
	t.Helper()
	select {
	case r := <-done:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("CancelTask did not return")
		return cancelResult{}
	}
}

// pollSession waits until session id's row satisfies match, and returns it.
func pollSession(t *testing.T, store *sqlSessionStore, id, want string, match func(*sessionRow) bool) *sessionRow {
	t.Helper()
	var last *sessionRow
	pollUntil(t, func() (bool, string) {
		row, err := store.GetSession(context.Background(), id)
		if err != nil {
			t.Fatalf("GetSession: %v", err)
		}
		last = row
		return match(row), fmt.Sprintf("session %s never reached %s, last seen: %+v", id, want, last)
	})
	return last
}

// pollReleased waits until ended reports a task's end and session sessionID is released.
func pollReleased(t *testing.T, h *serverRequestHandler, sessionID string, ended func(context.Context) (bool, string)) {
	t.Helper()
	pollUntil(t, func() (bool, string) {
		ctx := context.Background()
		done, what := ended(ctx)
		sess, err := h.sessions.store.GetSession(ctx, sessionID)
		return done && err == nil && sess.ownerPod == "" && !h.sessions.isActive(sessionID), fmt.Sprintf("%s and session %+v, %v, want the session released", what, sess, err)
	})
}

// pollUntil retries cond every 10ms, and fails the test with cond's last description once 10 seconds pass.
func pollUntil(t *testing.T, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		done, last := cond()
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(last)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// pollCancelRequested waits until a CancelTask recorded the cancellation request of task taskID.
func pollCancelRequested(t *testing.T, h *serverRequestHandler, taskID a2a.TaskID) {
	t.Helper()
	pollUntil(t, func() (bool, string) {
		task, err := h.sessions.store.SessionTask(context.Background(), taskID)
		return err == nil && task.cancelRequested, fmt.Sprintf("task %s never got a cancellation request", taskID)
	})
}

// pollCancelServed waits until a relay loop served the cancellation request of task taskID and released session sessionID.
func pollCancelServed(t *testing.T, h *serverRequestHandler, sessionID string, taskID a2a.TaskID) {
	t.Helper()
	pollReleased(t, h, sessionID, func(ctx context.Context) (bool, string) {
		task, err := h.sessions.store.SessionTask(ctx, taskID)
		return err == nil && task.ended, fmt.Sprintf("task %s = %+v, %v, want the request served", taskID, task, err)
	})
}

// TestServerRequestHandler_TasksShareSession confirms the tasks of a context run one after another in one session on the same actor, each with its own ID and history.
func TestServerRequestHandler_TasksShareSession(t *testing.T) {
	a := echoAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a})

	first, err := sendInContext(t, h, "one")
	if err != nil {
		t.Fatal(err)
	}
	second, err := sendInContext(t, h, "two")
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == second.ID || first.ContextID != "ctx-1" || second.ContextID != "ctx-1" {
		t.Fatalf("tasks %s in %s and %s in %s, want distinct tasks in the context's session ctx-1", first.ID, first.ContextID, second.ID, second.ContextID)
	}
	sessionID := first.ContextID
	actor := relay.ActorID(sessionID, "a")
	if !slices.Equal(a.Starts, []string{actor, actor}) || len(a.Deleted) != 0 {
		t.Errorf("started %v and deleted %v, want both tasks on the one kept actor %s", a.Starts, a.Deleted, actor)
	}
	if sess, err := h.sessions.store.GetSession(context.Background(), sessionID); err != nil || sess.state != sessionStateRunning || sess.ownerPod != "" {
		t.Errorf("session after its tasks = %+v, %v, want RUNNING and released for the next task", sess, err)
	}
	for _, tc := range []struct {
		task *a2a.Task
		want []string
	}{{first, []string{"one"}}, {second, []string{"two"}}} {
		got, err := storedTask(context.Background(), h, tc.task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(storedInputs(t, h, got.ID), tc.want) || got.Status.State != a2a.TaskStateCompleted {
			t.Errorf("task %s has history %v and state %s, want %v completed", got.ID, storedInputs(t, h, got.ID), got.Status.State, tc.want)
		}
	}
}

// TestServerRequestHandler_CalledActorsLiveWithSession confirms a task's end keeps the actors of the agents it called, as a task waiting for input does.
func TestServerRequestHandler_CalledActorsLiveWithSession(t *testing.T) {
	// assigned is the task ID checkpointd gave a's current task, which a real harness keeps for the task's later turns.
	var assigned a2a.TaskID
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == "b" {
			reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "b said "+relaytest.TextOf(relaytest.InMessage(in)))
			reply.Data.Task.ID = assigned
			return reply, nil
		}
		assigned = in.TaskID
		return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
	}}}
	b := calleeAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
	for _, text := range []string{"one", "two"} {
		if task, err := sendInContext(t, h, text); err != nil || task.Status.State != a2a.TaskStateCompleted {
			t.Fatalf("task %s = %+v, %v, want completed", text, task, err)
		}
	}
	actor := relay.ActorID("ctx-1", "b")
	if !slices.Equal(b.Starts, []string{actor, actor}) || len(b.Deleted) != 0 || len(a.Deleted) != 0 {
		t.Errorf("b started %v and deleted %v, a deleted %v, want both tasks to call b's one kept actor", b.Starts, b.Deleted, a.Deleted)
	}
}

// TestServerRequestHandler_OneTurnAtATime confirms a message to a context is rejected while another replica drives its session, and a new task is rejected while the previous task waits for input.
func TestServerRequestHandler_OneTurnAtATime(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}

	// A replica that drives the session holds it.
	sessionID := waiting.ContextID
	if claimed, err := h.sessions.store.ClaimSession(context.Background(), sessionID, "pod-1", "uid-1"); err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	if _, err := h.continueTaskInContext(t, waiting.ID, "answer"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Fatalf("continuing a task another replica drives = %v, want ErrUnsupportedOperation", err)
	}
	if _, err := sendInContext(t, h, "next"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Fatalf("new task while another replica drives the session = %v, want ErrUnsupportedOperation", err)
	}
	releaseRow(t, h.sessions.store, sessionID)

	// A task waiting for input must be answered or canceled before the context's next task starts.
	if _, err := sendInContext(t, h, "next"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Fatalf("new task while task %s waits for input = %v, want ErrUnsupportedOperation", waiting.ID, err)
	}
	// The holder of the refused message releases the session once it has nothing left to do.
	if sess := pollOwnerPod(t, h.sessions.store, sessionID, ""); sess.taskID != string(waiting.ID) {
		t.Errorf("session after the rejected task = %+v, want it released with task %s", sess, waiting.ID)
	}
	if canceled, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: waiting.ID}); err != nil || canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("canceling the waiting task = %+v, %v, want canceled", canceled, err)
	}
	pollCancelServed(t, h, sessionID, waiting.ID)
	next, err := sendInContext(t, h, "next")
	if err != nil || next.ContextID != sessionID || next.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("next task = %+v, %v, want it completed in session %s", next, err, sessionID)
	}
	if _, err := h.continueTaskInContext(t, waiting.ID, "answer"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Errorf("continuing the canceled task = %v, want ErrUnsupportedOperation", err)
	}
}

// continueTaskInContext sends text as a continuation of task taskID.
func (h *serverRequestHandler) continueTaskInContext(t *testing.T, taskID a2a.TaskID, text string) (*a2a.Task, error) {
	t.Helper()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
	msg.TaskID = taskID
	result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
	if err != nil {
		return nil, err
	}
	return result.(*a2a.Task), nil
}

// TestServerRequestHandler_CancelWaitingTaskKeepsSession confirms canceling a task that waits for input cancels only that task, and the context's next task continues in the same session.
func TestServerRequestHandler_CancelWaitingTaskKeepsSession(t *testing.T) {
	a := echoAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a})
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	// CancelTask waits until the salvage pass it woke ends the task.
	got, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: waiting.ID})
	if err != nil || got.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled", got, err)
	}
	sessionID := waiting.ContextID
	pollCancelServed(t, h, sessionID, waiting.ID)
	if canceled, err := storedTask(context.Background(), h, waiting.ID); err != nil || canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("task = %+v, %v, want canceled", canceled, err)
	}
	if sess := pollSessionState(t, h.sessions.store, sessionID, sessionStateRunning); sess.id != "ctx-1" || len(a.Deleted) != 0 {
		t.Errorf("session after the cancellation = %+v and deleted actors %v, want it kept for the context", sess, a.Deleted)
	}
	next, err := sendInContext(t, h, "next")
	if err != nil || next.ContextID != sessionID || next.Status.State != a2a.TaskStateCompleted {
		t.Errorf("next task = %+v, %v, want it completed in session %s", next, err, sessionID)
	}
}

// pendingCallSession creates the session of context ctx-1 of agent "a" whose task is Working while a's call to b is pending, and returns its task.
// When calleeStarted is true, b's turn for the call was logged as started but never finished.
func pendingCallSession(t *testing.T, h *serverRequestHandler, calleeStarted bool) a2a.TaskID {
	t.Helper()
	ctx := context.Background()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
	msg.ContextID = "ctx-1"
	bootstrap := newBootstrap("a", msg)
	bootstrap.TaskID = a2a.NewTaskID()
	bootstrap.StepID = "step-1"
	if err := h.sessions.store.CreateSession(ctx, "ctx-1", string(bootstrap.TaskID), "a", "", "pod-0", "uid-0", bootstrap); err != nil {
		t.Fatal(err)
	}
	call := &hop.Envelope{From: "a", To: "b", Correlation: "call-1", StepID: "step-2", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}
	actor := relay.ActorID("ctx-1", "a")
	events := []*proto.StepEvent{
		{ConversationId: actor, AgentId: "a", SessionId: "ctx-1", Steps: []*proto.Step{relay.InputStep(mustJSON(t, bootstrap))}, State: proto.State_STATE_PENDING},
		{ConversationId: actor, SessionId: "ctx-1", Steps: []*proto.Step{relaytest.TextStep(mustJSON(t, call))}, State: proto.State_STATE_PENDING},
		{ConversationId: actor, SessionId: "ctx-1", State: proto.State_STATE_COMPLETED},
	}
	if calleeStarted {
		events = append(events, &proto.StepEvent{ConversationId: relay.ActorID("ctx-1", "b"), AgentId: "b", SessionId: "ctx-1", Steps: []*proto.Step{relay.InputStep(mustJSON(t, call))}, State: proto.State_STATE_PENDING})
	}
	for _, ev := range events {
		if _, err := h.sessions.relayer.Log.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	// The task store took the client's message when it accepted the task.
	if err := publishAsTask(ctx, h.tasks(), "ctx-1", "a", msg, &a2a.Task{ID: bootstrap.TaskID, ContextID: "ctx-1", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}); err != nil {
		t.Fatal(err)
	}
	releaseRow(t, h.sessions.store, "ctx-1")
	return bootstrap.TaskID
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// stateOf returns the state of the task in carries, or unspecified when in carries a bare message.
func stateOf(in *hop.Envelope) a2a.TaskState {
	if in.Data.Task == nil {
		return a2a.TaskStateUnspecified
	}
	return in.Data.Task.Status.State
}

// calleeAgent is agent "b", which answers every call of a.
func calleeAgent() *relaytest.FakeDeleterHarness {
	return &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return answeringB(in), nil
	}}}
}

// callerAgent is agent "a", which records the state of each answer b gives it in answers.
// It answers b with another call when callAgain is set and with a completed task otherwise, and it echoes every other input.
func callerAgent(answers *[]a2a.TaskState, callAgain bool) *relaytest.FakeDeleterHarness {
	return &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.Cancel {
			// A cancellation ends the task canceled, as a2a-go's default AgentExecutor.Cancel does.
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, "echo:"), nil
		}
		if in.From != "b" {
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "echo:"+relaytest.TextOf(relaytest.InMessage(in))), nil
		}
		*answers = append(*answers, stateOf(in))
		if callAgain {
			return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("again")), Type: hop.DataTypeMessage}}, nil
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "b answered"), nil
	}}}
}

// withMaxCancellationTurn sets the relay's --max-cancellation-turn to n for the rest of the test.
func withMaxCancellationTurn(t *testing.T, n int) {
	t.Helper()
	relay.SetMaxCancellationTurn(n)
	// -1, the default, lets a compensation finish.
	t.Cleanup(func() { relay.SetMaxCancellationTurn(-1) })
}

// assertNextTaskRuns confirms the context's next task completes in session ctx-1, and that the canceled task taskID stays canceled with the client messages wantInputs.
func assertNextTaskRuns(t *testing.T, h *serverRequestHandler, taskID a2a.TaskID, wantInputs ...string) {
	t.Helper()
	next, err := sendInContext(t, h, "next")
	if err != nil || next.ContextID != "ctx-1" || next.Status.State != a2a.TaskStateCompleted || !slices.Equal(storedInputs(t, h, next.ID), []string{"next"}) {
		t.Fatalf("next task = %+v, %v, want it completed in session ctx-1 answering only next", next, err)
	}
	if got, err := storedTask(context.Background(), h, taskID); err != nil || got.Status.State != a2a.TaskStateCanceled || !slices.Equal(storedInputs(t, h, got.ID), wantInputs) {
		t.Errorf("canceled task = %+v with inputs %v, %v, want it to stay canceled with inputs %v", got, storedInputs(t, h, taskID), err, wantInputs)
	}
}

// TestServerRequestHandler_CancelUnwindsTask confirms canceling a task answers its pending call with the cancellation, while a callee turn that already started finishes and the cancellation replaces its reply.
// Either way the task reads canceled only once the first agent answers, and the session then takes the context's next task.
func TestServerRequestHandler_CancelUnwindsTask(t *testing.T) {
	for _, calleeStarted := range []bool{false, true} {
		t.Run(map[bool]string{false: "call not delivered", true: "callee turn started"}[calleeStarted], func(t *testing.T) {
			var answers []a2a.TaskState
			a, b := callerAgent(&answers, false), calleeAgent()
			h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
			taskID := pendingCallSession(t, h, calleeStarted)

			// CancelTask returns once the first agent answered and the task ended canceled.
			if canceled, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID}); err != nil || canceled.Status.State != a2a.TaskStateCanceled {
				t.Fatalf("CancelTask = %+v, %v, want canceled", canceled, err)
			}
			pollCancelServed(t, h, "ctx-1", taskID)
			pollSessionState(t, h.sessions.store, "ctx-1", sessionStateRunning)
			wantAnswers, wantStarts := []a2a.TaskState{a2a.TaskStateCanceled}, []string(nil)
			if calleeStarted {
				wantStarts = []string{relay.ActorID("ctx-1", "b")}
			}
			if !slices.Equal(answers, wantAnswers) || !slices.Equal(b.Starts, wantStarts) {
				t.Errorf("a got answers %v and b started %v, want %v and %v", answers, b.Starts, wantAnswers, wantStarts)
			}
			if len(a.Deleted) != 0 || len(b.Deleted) != 0 {
				t.Errorf("deleted actors %v and %v, want the session's actors kept", a.Deleted, b.Deleted)
			}
			assertNextTaskRuns(t, h, taskID, "work")
		})
	}
}

// TestServerRequestHandler_CancelAfterAnswerKeepsAnswer confirms a task whose first agent answers before any agent learns of its cancellation keeps that answer.
func TestServerRequestHandler_CancelAfterAnswerKeepsAnswer(t *testing.T) {
	var taskID a2a.TaskID
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.Cancel {
			t.Error("a's handler ran, want its final answer to stand without it")
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done")
		reply.Data.Task.ID = taskID
		return reply, nil
	}}}
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": calleeAgent()})
	taskID = pendingCallSession(t, h, false)
	// b's reply was already delivered, so a's turn for it is running when the cancellation arrives.
	answer := relaytest.ReplyFrom(nil, "b", "a", "ok")
	answer.Correlation, answer.StepID = "call-1", "step-3"
	if _, err := h.sessions.relayer.Log.Append(context.Background(), &proto.StepEvent{ConversationId: relay.ActorID("ctx-1", "a"), AgentId: "a", SessionId: "ctx-1", Steps: []*proto.Step{relay.InputStep(mustJSON(t, answer))}, State: proto.State_STATE_PENDING}); err != nil {
		t.Fatal(err)
	}

	// The first agent's answer stands, so the cancellation fails as a2a-go's server fails it.
	if got, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID}); !errors.Is(err, a2a.ErrTaskNotCancelable) {
		t.Fatalf("CancelTask = %+v, %v, want ErrTaskNotCancelable", got, err)
	}
	pollCancelServed(t, h, "ctx-1", taskID)
	if got, err := storedTask(context.Background(), h, taskID); err != nil || got.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task = %+v, %v, want it completed with its first agent's answer", got, err)
	}
	if _, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID}); !errors.Is(err, a2a.ErrTaskNotCancelable) {
		t.Errorf("CancelTask of the completed task = %v, want ErrTaskNotCancelable", err)
	}
}

// TestServerRequestHandler_CancelWhileOwnedServedAfterRelease confirms a cancellation of a waiting task whose session a holder that never serves requests owns is served once that holder releases the session.
// Until then the task reads as it waits and nothing publishes it canceled, and a salvage pass after the release ends it.
func TestServerRequestHandler_CancelWhileOwnedServedAfterRelease(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// This replica holds the session, as idle retention does while it checks the session.
	if claimed, err := h.sessions.store.ClaimSession(ctx, "ctx-1", h.sessions.podName, h.sessions.podUID); err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	release, ok := occupy(h.sessions, "ctx-1")
	if !ok {
		t.Fatal("this process already drives the session")
	}
	// Another replica has its own sessions on the same database.
	otherSessions := newTestSessions(t, h.sessions.relayer.Controller, h.sessions.relayer.Log, h.sessions.store, "pod-1", "uid-1")
	otherSessions.wake = nil
	other := serverRequestHandler{agent: h.agent, sessions: otherSessions, recorder: h.recorder}
	canceled := cancelInBackground(&other, waiting.ID)
	pollCancelRequested(t, h, waiting.ID)
	select {
	case r := <-canceled:
		t.Fatalf("CancelTask through another replica = %+v, %v while the holder holds the session, want it to wait", r.task, r.err)
	default:
	}
	if slices.Contains(pub.snapshot(), published{waiting.ID, a2a.TaskStateCanceled}) {
		t.Fatalf("published %v while the holder holds the session, want no cancellation yet", pub.snapshot())
	}
	if n, err := other.sessions.ServeCancellations(ctx, h.tasks()); err != nil || n != 0 {
		t.Fatalf("a salvage pass while the holder holds the session = %d, %v, want nothing claimed", n, err)
	}

	release()
	releaseRow(t, h.sessions.store, "ctx-1")
	// A release wakes this process's cancellation loop too, so either pass may be the one that serves the request, and what follows checks that it was served.
	if _, err := other.sessions.ServeCancellations(ctx, h.tasks()); err != nil {
		t.Fatalf("ServeCancellations: %v", err)
	}
	if r := awaitCancel(t, canceled); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("CancelTask after the salvage pass = %+v, %v, want canceled", r.task, r.err)
	}
	pollCancelServed(t, &other, "ctx-1", waiting.ID)
	if !slices.Contains(pub.snapshot(), published{waiting.ID, a2a.TaskStateCanceled}) {
		t.Errorf("published %v, want the task published canceled", pub.snapshot())
	}
	next, err := sendInContext(t, h, "next")
	if err != nil || next.Status.State != a2a.TaskStateCompleted {
		t.Errorf("next task = %+v, %v, want it completed", next, err)
	}
}

// TestServerRequestHandler_CancelWaitsForRunningTurn confirms canceling a task lets the turn its first agent runs finish, and then answers the turn's call with the cancellation.
// The task reads canceled only once it ended, a second cancellation is ignored, the canceled task's send returns canceled, and the context takes no message until then.
func TestServerRequestHandler_CancelWaitsForRunningTurn(t *testing.T) {
	for _, otherReplica := range []bool{false, true} {
		t.Run(map[bool]string{false: "same replica", true: "other replica"}[otherReplica], func(t *testing.T) {
			var answers []a2a.TaskState
			started, release := make(chan a2a.TaskID, 1), make(chan struct{})
			a := callerAgent(&answers, false)
			answer := a.Respond
			a.Respond = func(in *hop.Envelope) (*hop.Envelope, error) {
				switch {
				case relaytest.TextOf(relaytest.InMessage(in)) == "work" && in.From == relay.CheckpointdIdentity:
					reply := relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "work")
					reply.Correlation = in.StepID
					return reply, nil
				case in.From == "a":
					started <- in.Data.Task.ID
					<-release
					return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
				}
				return answer(in)
			}
			b := calleeAgent()
			h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
			sent := make(chan a2a.SendMessageResult, 1)
			go func() {
				msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
				msg.ContextID = "ctx-1"
				result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
				if err != nil {
					t.Errorf("the canceled task's send = %v, want its result", err)
				}
				sent <- result
			}()
			taskID := <-started

			canceler := h
			if otherReplica {
				// Another replica has its own sessions on the same database.
				canceler = &serverRequestHandler{agent: h.agent, sessions: newTestSessions(t, h.sessions.relayer.Controller, h.sessions.relayer.Log, h.sessions.store, "pod-1", "uid-1"), recorder: h.recorder}
			}
			// Both cancellations wait for the running turn and its compensation, and a second one changes nothing.
			first, second := cancelInBackground(canceler, taskID), cancelInBackground(h, taskID)
			pollCancelRequested(t, h, taskID)
			if task, err := h.sessions.store.SessionTask(context.Background(), taskID); err != nil || !task.cancelRequested || task.ended {
				t.Fatalf("task while the turn runs = %+v, %v, want a request on a task that has not ended", task, err)
			}
			if _, err := sendInContext(t, h, "early"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
				t.Errorf("a new task while the canceled task runs = %v, want ErrUnsupportedOperation", err)
			}
			select {
			case r := <-first:
				t.Fatalf("CancelTask = %+v, %v while the turn runs, want it to wait", r.task, r.err)
			default:
			}
			close(release)
			if result := <-sent; result == nil || result.(*a2a.Task).Status.State != a2a.TaskStateCanceled {
				t.Errorf("the canceled task's send returned %+v, want the canceled task", result)
			}
			for _, done := range []<-chan cancelResult{first, second} {
				if r := awaitCancel(t, done); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
					t.Errorf("CancelTask once the task ended = %+v, %v, want canceled", r.task, r.err)
				}
			}
			pollOwnerPod(t, h.sessions.store, "ctx-1", "")
			pollSessionState(t, h.sessions.store, "ctx-1", sessionStateRunning)
			if !slices.Equal(answers, []a2a.TaskState{a2a.TaskStateCanceled}) || len(b.Starts) != 0 {
				t.Errorf("a got answers %v and b started %v, want the call answered with the cancellation and b never run", answers, b.Starts)
			}
			// The agent's answer to its cancel turn, which a2a-go's AgentExecutor.Cancel gives, is the canceled status's message.
			if got, err := storedTask(context.Background(), h, taskID); err != nil || relaytest.TextOf(got.Status.Message) != "echo:" {
				t.Errorf("canceled task = %+v with message %q and history %v, %v, want the agent's answer to the cancellation as its status message", got, relaytest.TextOf(got.Status.Message), storedInputs(t, h, got.ID), err)
			}
			assertNextTaskRuns(t, h, taskID, "work")
		})
	}
}

// TestServerRequestHandler_CancelReplacesDeepReply confirms that in a chain a -> b -> c, a cancellation during c's turn reaches b in place of c's reply, and that b's own reply then reaches a as usual.
func TestServerRequestHandler_CancelReplacesDeepReply(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	var aAnswers []a2a.TaskState
	var bAnswer *hop.Envelope
	var aCall string
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.Cancel {
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, ""), nil
		}
		switch in.From {
		case relay.CheckpointdIdentity:
			reply := relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "work")
			reply.Correlation = in.StepID
			return reply, nil
		case "a":
			return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("ask b")), Type: hop.DataTypeMessage}}, nil
		}
		aAnswers = append(aAnswers, stateOf(in))
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "a done"), nil
	}}}
	b := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == "a" {
			aCall = in.Correlation
			return &hop.Envelope{From: "b", To: "c", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("ask c")), Type: hop.DataTypeMessage}}, nil
		}
		bAnswer = in
		reply := relaytest.ReplyFrom(in, "b", "a", "b done")
		reply.Correlation = aCall
		return reply, nil
	}}}
	c := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		started <- struct{}{}
		<-release
		reply := relaytest.TaskReply(in, "c", "b", a2a.TaskStateCompleted, "c done")
		reply.Correlation = in.Correlation
		reply.Data.Task.ID, reply.Data.Task.ContextID = "c-task", "c-context"
		return reply, nil
	}}}
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b, "c": c})
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
	msg.ContextID = "ctx-1"
	sent := make(chan a2a.SendMessageResult, 1)
	go func() {
		result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
		if err != nil {
			t.Errorf("the canceled task's send = %v, want its result", err)
		}
		sent <- result
	}()
	<-started
	sess, err := h.sessions.store.GetSession(context.Background(), "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	taskID := a2a.TaskID(sess.taskID)

	done := cancelInBackground(h, taskID)
	pollCancelRequested(t, h, taskID)
	close(release)
	if r := awaitCancel(t, done); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled", r.task, r.err)
	}
	if result := <-sent; result == nil || result.(*a2a.Task).Status.State != a2a.TaskStateCanceled {
		t.Errorf("the canceled task's send returned %+v, want the canceled task", result)
	}
	pollCancelServed(t, h, "ctx-1", taskID)
	if bAnswer == nil || bAnswer.From != "c" || !bAnswer.Reply || bAnswer.Data.Task == nil {
		t.Fatalf("b got answer %+v, want a task from c", bAnswer)
	}
	if task := bAnswer.Data.Task; task.Status.State != a2a.TaskStateCanceled || task.ID != "c-task" || task.ContextID != "c-context" || task.Status.Message != nil {
		t.Errorf("b got task %+v, want c's task canceled without c's reply", task)
	}
	if !slices.Equal(aAnswers, []a2a.TaskState{a2a.TaskStateUnspecified}) {
		t.Errorf("a got answers %v, want b's own reply and no cancellation", aAnswers)
	}
}

// TestServerRequestHandler_CancelDeliversSelfReport confirms an agent's report to itself is delivered as usual after a cancellation, which its next call then gets.
func TestServerRequestHandler_CancelDeliversSelfReport(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	var answers []a2a.TaskState
	reported := false
	a := callerAgent(&answers, false)
	answer := a.Respond
	a.Respond = func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.Cancel {
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, ""), nil
		}
		switch in.From {
		case relay.CheckpointdIdentity:
			started <- struct{}{}
			<-release
			reply := relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "work")
			reply.Correlation = in.StepID
			return reply, nil
		case "a":
			reported = stateOf(in) == a2a.TaskStateWorking
			return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
		}
		return answer(in)
	}
	b := calleeAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
	msg.ContextID = "ctx-1"
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg}); err != nil {
			t.Errorf("the canceled task's send = %v, want its result", err)
		}
	}()
	<-started
	sess, err := h.sessions.store.GetSession(context.Background(), "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	taskID := a2a.TaskID(sess.taskID)

	done := cancelInBackground(h, taskID)
	pollCancelRequested(t, h, taskID)
	close(release)
	if r := awaitCancel(t, done); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled", r.task, r.err)
	}
	<-sent
	if !reported || !slices.Equal(answers, []a2a.TaskState{a2a.TaskStateCanceled}) || len(b.Starts) != 0 {
		t.Errorf("a reported %v, got answers %v, and b started %v, want its report delivered and its call answered with the cancellation", reported, answers, b.Starts)
	}
}

// TestServerRequestHandler_CancelRunsCompensation confirms the agent that learns of a cancellation may call other agents, whose calls are delivered as the task's compensation.
func TestServerRequestHandler_CancelRunsCompensation(t *testing.T) {
	var answers []a2a.TaskState
	var taskID a2a.TaskID
	a := callerAgent(&answers, false)
	answer := a.Respond
	a.Respond = func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == "b" && stateOf(in) == a2a.TaskStateCanceled {
			answers = append(answers, stateOf(in))
			return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("undo")), Type: hop.DataTypeMessage}}, nil
		}
		reply, err := answer(in)
		if in.From == "b" && reply != nil && reply.Data.Task != nil {
			// The compensation's answer is the canceled task's, which the agent's harness names by the ID checkpointd assigned, as checkAssignedTaskID requires.
			reply.Data.Task.ID = taskID
		}
		return reply, err
	}
	b := calleeAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
	taskID = pendingCallSession(t, h, false)

	if canceled, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID}); err != nil || canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled once the compensation answered", canceled, err)
	}
	pollCancelServed(t, h, "ctx-1", taskID)
	if !slices.Equal(answers, []a2a.TaskState{a2a.TaskStateCanceled, a2a.TaskStateUnspecified}) || len(b.Starts) != 1 {
		t.Errorf("a got answers %v and b started %v, want the cancellation and then b's answer to the compensation's call", answers, b.Starts)
	}
	got, err := storedTask(context.Background(), h, taskID)
	// The agent answered the compensation, so it then gets its cancel turn, whose answer is the canceled status's message, as AgentExecutor.Cancel's is in a2a-go.
	if err != nil || got.Status.State != a2a.TaskStateCanceled || relaytest.TextOf(got.Status.Message) != "echo:" {
		t.Errorf("canceled task = %+v with message %q, %v, want it canceled with the answer to its cancel turn", got, relaytest.TextOf(got.Status.Message), err)
	}
	// A cancellation is idempotent, so canceling the canceled task again returns it, as a2a-go's server does.
	if again, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID}); err != nil || again.Status.State != a2a.TaskStateCanceled {
		t.Errorf("CancelTask of the canceled task = %+v, %v, want it canceled", again, err)
	}
	assertNextTaskRuns(t, h, taskID, "work")
}

// TestServerRequestHandler_MaxCancellationTurn confirms a canceled task whose compensation keeps calling exchanges at most --max-cancellation-turn turns, and the rewound session then takes the context's next task.
// The first turn answers the pending call with the cancellation, and the compensation's later calls reach b.
func TestServerRequestHandler_MaxCancellationTurn(t *testing.T) {
	for _, tc := range []struct {
		limit       int
		wantAnswers []a2a.TaskState
		wantStarts  int
	}{
		{0, nil, 0},
		{1, []a2a.TaskState{a2a.TaskStateCanceled}, 0},
		{3, []a2a.TaskState{a2a.TaskStateCanceled, a2a.TaskStateUnspecified}, 1},
	} {
		t.Run(fmt.Sprintf("limit %d", tc.limit), func(t *testing.T) {
			withMaxCancellationTurn(t, tc.limit)
			var answers []a2a.TaskState
			a, b := callerAgent(&answers, true), calleeAgent()
			h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
			taskID := pendingCallSession(t, h, false)

			if canceled, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: taskID}); err != nil || canceled.Status.State != a2a.TaskStateCanceled {
				t.Fatalf("CancelTask = %+v, %v, want canceled", canceled, err)
			}
			pollCancelServed(t, h, "ctx-1", taskID)
			pollSessionState(t, h.sessions.store, "ctx-1", sessionStateRunning)
			if !slices.Equal(answers, tc.wantAnswers) || len(b.Starts) != tc.wantStarts {
				t.Errorf("a got answers %v and b started %v, want %v and %d starts", answers, b.Starts, tc.wantAnswers, tc.wantStarts)
			}
			assertNextTaskRuns(t, h, taskID, "work")
			if !slices.Equal(answers, tc.wantAnswers) {
				t.Errorf("a got answers %v after the next task, want the rewound calls never answered again", answers)
			}
		})
	}
}

// TestServerRequestHandler_ResumedCompensationKeepsCounting confirms a session resumed during a canceled task's compensation counts the turns delivered before the crash, and delivers no second cancellation.
func TestServerRequestHandler_ResumedCompensationKeepsCounting(t *testing.T) {
	withMaxCancellationTurn(t, 1)
	var answers []a2a.TaskState
	a := callerAgent(&answers, true)
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": calleeAgent()})
	taskID := pendingCallSession(t, h, false)
	ctx := context.Background()
	if claimed, err := h.sessions.store.ClaimSession(ctx, "ctx-1", "pod-0", "uid-0"); err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	s, _, _, err := loadServerSession(ctx, h.sessions.store, h.sessions.relayer.Log, h.tasks(), "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.sessions.store.RequestCancel(ctx, taskID, "ctx-1"); err != nil {
		t.Fatal(err)
	}
	// The crashed replica delivered the cancellation, which a answered with another call.
	if err := s.ss.relayer.AppendRecord(ctx, s.relaySession(), relay.Record{Compensating: taskID}); err != nil {
		t.Fatal(err)
	}
	answered := relay.CanceledAnswer(&hop.Envelope{From: "a", To: "b", Correlation: "call-1"})
	answered.StepID = "step-3"
	again := &hop.Envelope{From: "a", To: "b", Correlation: "step-3", StepID: "step-3", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("again")), Type: hop.DataTypeMessage}}
	actor := relay.ActorID("ctx-1", "a")
	for _, ev := range []*proto.StepEvent{
		{ConversationId: actor, AgentId: "a", SessionId: "ctx-1", Steps: []*proto.Step{relay.InputStep(mustJSON(t, answered))}, State: proto.State_STATE_PENDING},
		{ConversationId: actor, SessionId: "ctx-1", Steps: []*proto.Step{relaytest.TextStep(mustJSON(t, again))}, State: proto.State_STATE_PENDING},
		{ConversationId: actor, SessionId: "ctx-1", State: proto.State_STATE_COMPLETED},
	} {
		if _, err := h.sessions.relayer.Log.Append(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	resumeHeld(t, h.sessions, "ctx-1", h.tasks())
	pollOwnerPod(t, h.sessions.store, "ctx-1", "")
	pollSessionState(t, h.sessions.store, "ctx-1", sessionStateRunning)
	if len(answers) != 0 {
		t.Errorf("a got answers %v after the resume, want the session rewound without another turn", answers)
	}
	assertNextTaskRuns(t, h, taskID, "work")
}

// TestServerRequestHandler_NextTaskWaitsForUnfinishedTurn confirms a session left in the middle of a task's turn rejects a new task, and the rejecting holder finishes the turn instead of releasing it unfinished.
func TestServerRequestHandler_NextTaskWaitsForUnfinishedTurn(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent(), "b": echoAgent()})
	taskID := pendingCallSession(t, h, false)

	if _, err := sendInContext(t, h, "next"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Fatalf("next task = %v, want ErrUnsupportedOperation", err)
	}
	// The holder that took the session for the refused message drives the unfinished turn, and the session keeps its task.
	if sess, err := h.sessions.store.GetSession(context.Background(), "ctx-1"); err != nil || sess.taskID != string(taskID) {
		t.Errorf("session after the rejected task = %+v, %v, want it to keep task %s", sess, err, taskID)
	}
}

// TestServerRequestHandler_EndContext confirms ending a context tears its session down, and the ended context takes no new task.
func TestServerRequestHandler_EndContext(t *testing.T) {
	a := echoAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": a})
	if _, err := sendInContext(t, h, "one"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if contexts, err := h.Contexts(ctx); err != nil || contexts["ctx-1"] != "a" {
		t.Fatalf("Contexts = %v, %v, want ctx-1 of a", contexts, err)
	}
	endAndServe(t, h.sessions, h.tasks(), "ctx-1", func() (bool, error) { return h.EndContext(ctx, "ctx-1", "a") })
	if !slices.Equal(a.Deleted, []string{relay.ActorID("ctx-1", "a")}) {
		t.Errorf("deleted actors %v, want the session's actor", a.Deleted)
	}
	if contexts, err := h.Contexts(ctx); err != nil || len(contexts) != 0 {
		t.Errorf("Contexts after EndContext = %v, %v, want none", contexts, err)
	}
	if _, err := sendInContext(t, h, "two"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Errorf("a new task of the ended context = %v, want ErrUnsupportedOperation", err)
	}
}

// TestServerRequestHandler_ContextIsGenerated confirms a message without a context starts a new context, whose session is the context.
func TestServerRequestHandler_ContextIsGenerated(t *testing.T) {
	var received string
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		received = relaytest.InMessage(in).ContextID
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}}
	h := newTestHandler(t, map[string]harness.Harness{"a": a})
	result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))})
	if err != nil {
		t.Fatal(err)
	}
	if session := result.(*a2a.Task).ContextID; received == "" || session != received {
		t.Errorf("agent got context %q and the task ran in session %q, want a generated context that is its session", received, session)
	}
}

// TestServerRequestHandler_ContextOfAnotherAgent confirms a context belongs to the agent whose task started it.
func TestServerRequestHandler_ContextOfAnotherAgent(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent(), "b": echoAgent()})
	if _, err := sendInContext(t, h, "one"); err != nil {
		t.Fatal(err)
	}
	other := *h
	other.agent = "b"
	if _, err := sendInContext(t, &other, "two"); !errors.Is(err, a2a.ErrInvalidParams) {
		t.Errorf("b's task in a's context = %v, want ErrInvalidParams", err)
	}
}

// TestServerRequestHandler_NextTaskAfterInvalidAnswer confirms a task whose agent answers with a task checkpointd did not assign fails at once, its self-continuation is never delivered, and the context's next task then runs.
func TestServerRequestHandler_NextTaskAfterInvalidAnswer(t *testing.T) {
	for _, midTurn := range []bool{false, true} {
		t.Run(map[bool]string{false: "final reply", true: "self-continuation"}[midTurn], func(t *testing.T) {
			var mu sync.Mutex
			var resumed, bad int
			a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				mu.Lock()
				defer mu.Unlock()
				if in.From == "a" {
					// The failed task's self-continuation is never delivered.
					resumed++
					return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "late"), nil
				}
				if relaytest.TextOf(relaytest.InMessage(in)) != "bad" {
					return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "echo:"+relaytest.TextOf(relaytest.InMessage(in))), nil
				}
				// A task under an ID checkpointd did not assign is an answer a2a doesn't allow.
				bad++
				reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "bad")
				if midTurn {
					reply = &hop.Envelope{From: "a", To: "a", Correlation: in.StepID, Data: hop.Data{Task: &a2a.Task{ContextID: "ctx-1", Status: a2a.TaskStatus{State: a2a.TaskStateSubmitted}}, Type: hop.DataTypeTask}}
				}
				reply.Data.Task.ID = "agent-chosen"
				return reply, nil
			}}}
			h := newTestHandler(t, map[string]harness.Harness{"a": a})
			failed, err := sendInContext(t, h, "bad")
			if err != nil || failed.Status.State != a2a.TaskStateFailed {
				t.Fatalf("SendMessage = %+v, %v, want the failed task", failed, err)
			}
			sessionID := "ctx-1"
			pollOwnerPod(t, h.sessions.store, sessionID, "")
			next, err := sendInContext(t, h, "next")
			if err != nil || next.ContextID != sessionID || next.Status.State != a2a.TaskStateCompleted || !slices.Equal(storedInputs(t, h, next.ID), []string{"next"}) {
				t.Fatalf("next task = %+v, %v, want it completed in session %s answering only next", next, err, sessionID)
			}
			mu.Lock()
			defer mu.Unlock()
			if bad != 1 || resumed != 0 {
				t.Errorf("the invalid turn ran %d times and its self-continuation %d times, want once and never", bad, resumed)
			}
			if got, err := storedTask(context.Background(), h, failed.ID); err != nil || got.Status.State != a2a.TaskStateFailed {
				t.Errorf("failed task after the next one = %+v, %v, want it still failed", got, err)
			}
		})
	}
}

// TestSalvage_ServesReleasedCancellation confirms salvage serves a cancellation request of a RUNNING session nobody owns.
// A session nobody owns that has no request stays released, since it waits for its context's next message.
func TestSalvage_ServesReleasedCancellation(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	ctx := context.Background()
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	if sessions, err := h.sessions.store.ListReleasedCancellations(ctx); err != nil || len(sessions) != 0 {
		t.Fatalf("released sessions = %v, %v, want none while no request waits", sessions, err)
	}
	// CancelTask recorded the request without waking any salvage loop.
	if err := h.sessions.store.RequestCancel(ctx, waiting.ID, "ctx-1"); err != nil {
		t.Fatal(err)
	}
	// The salvage of dead owners' sessions leaves a released session to the cancellation loop.
	if n, err := h.sessions.Salvage(ctx, h.tasks(), &fakePodExistenceChecker{alive: map[string]bool{}, t: t}, "ns"); err != nil || n != 0 {
		t.Fatalf("salvage = %d, %v, want the released session left alone", n, err)
	}

	// A release wakes this process's cancellation loop too, so either pass may be the one that serves the request, and what follows checks that it was served.
	if _, err := h.sessions.ServeCancellations(ctx, h.tasks()); err != nil {
		t.Fatalf("ServeCancellations: %v", err)
	}
	pollCancelServed(t, h, "ctx-1", waiting.ID)
	if got, err := storedTask(ctx, h, waiting.ID); err != nil || got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task after salvage = %+v, %v, want canceled", got, err)
	}
	if sessions, err := h.sessions.store.ListReleasedCancellations(ctx); err != nil || len(sessions) != 0 {
		t.Errorf("released sessions after salvage = %v, %v, want none", sessions, err)
	}
}

// TestEndContext_FinishesReleasedTermination confirms the termination loop finishes a TERMINATING session nobody owns, such as one whose holder was stopped by an earlier end.
func TestEndContext_FinishesReleasedTermination(t *testing.T) {
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	s, err := newServerSession(ctx, store, el, "a", "pod-0", "uid-0", relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkTerminating(ctx, s.id); err != nil {
		t.Fatal(err)
	}
	releaseRow(t, store, s.id)

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-1", "uid-1"), recorder: &recordingRecorder{}}
	endAndServe(t, h.sessions, h.tasks(), s.id, func() (bool, error) { return h.EndContext(ctx, s.id, "a") })
	pollOwnerPod(t, store, s.id, "")
	if !slices.Equal(a.Deleted, []string{relay.ActorID(s.id, "a")}) {
		t.Errorf("deleted actors %v, want the session's actor", a.Deleted)
	}
}

// pollPublished waits until the task store took task taskID's end and session sessionID is released.
func pollPublished(t *testing.T, h *serverRequestHandler, sessionID string, taskID a2a.TaskID) {
	t.Helper()
	pollReleased(t, h, sessionID, func(ctx context.Context) (bool, string) {
		task, err := h.sessions.store.SessionTask(ctx, taskID)
		return err == nil && task.endPublished, fmt.Sprintf("task %s = %+v, %v, want the end published", taskID, task, err)
	})
}

// TestPublish_FailedStopCaughtUpBySync confirms an end the task store could not take neither keeps the session held nor is lost, since the task store sync publishes it once the store is back.
func TestPublish_FailedStopCaughtUpBySync(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	ctx := context.Background()
	pub.setPublishErr(errors.New("task store is down"))
	// The answer is what the store holds, so the log shows the task ended.
	done, err := sendInContext(t, h, "one")
	if err != nil || logState(t, h, done.ID) != a2a.TaskStateCompleted {
		t.Fatalf("task while the store is down = %+v, %v, want it completed in the log", done, err)
	}
	if task, err := h.sessions.store.SessionTask(ctx, done.ID); err != nil || !task.ended || task.endPublished {
		t.Fatalf("task row = %+v, %v, want an end the store has not taken", task, err)
	}
	pollOwnerPod(t, h.sessions.store, "ctx-1", "")

	pub.setPublishErr(nil)
	if n, err := h.sessions.SyncTaskStore(ctx, h.tasks()); err != nil || n != 1 {
		t.Fatalf("SyncTaskStore = %d, %v, want the session", n, err)
	}
	pollPublished(t, h, "ctx-1", done.ID)
	if got := pub.snapshot(); !slices.Contains(got, published{done.ID, a2a.TaskStateCompleted}) {
		t.Errorf("published %v, want the task completed", got)
	}
	// A session whose store is down still takes the context's next message.
	pub.setPublishErr(errors.New("task store is down"))
	if next, err := sendInContext(t, h, "next"); err != nil || logState(t, h, next.ID) != a2a.TaskStateCompleted {
		t.Fatalf("next task = %+v, %v, want it completed in the log while the task store is down", next, err)
	}
}

// TestPublish_RejectedStopIsNotRetried confirms a stopping status the task store rejects for good is never retried.
func TestPublish_RejectedStopIsNotRetried(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = &recordingRecorder{publishErr: errPublishRejected}
	ctx := context.Background()
	// The store keeps what it holds, so the log shows the task ended.
	done, err := sendInContext(t, h, "one")
	if err != nil || logState(t, h, done.ID) != a2a.TaskStateCompleted {
		t.Fatalf("task = %+v, %v, want it completed in the log", done, err)
	}
	if task, err := h.sessions.store.SessionTask(ctx, done.ID); err != nil || !task.ended {
		t.Errorf("task row = %+v, %v, want it ended with no publish left", task, err)
	}
	if sessions, err := h.sessions.store.ListReleasedCancellations(ctx); err != nil || len(sessions) != 0 {
		t.Errorf("released sessions = %v, %v, want none", sessions, err)
	}
}

// TestTermination_DoesNotWaitForPublish confirms a session whose ended task the task store could not take still terminates, and the task store sync publishes the end once the store is back.
func TestTermination_DoesNotWaitForPublish(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	ctx := context.Background()
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	pub.setPublishErr(errors.New("task store is down"))
	endAndServe(t, h.sessions, h.tasks(), "ctx-1", func() (bool, error) { return h.EndContext(ctx, "ctx-1", "a") })
	pollOwnerPod(t, h.sessions.store, "ctx-1", "")

	pub.setPublishErr(nil)
	if n, err := h.sessions.SyncTaskStore(ctx, h.tasks()); err != nil || n != 1 {
		t.Fatalf("SyncTaskStore = %d, %v, want the session", n, err)
	}
	pollPublished(t, h, "ctx-1", waiting.ID)
	if got := pub.snapshot(); !slices.Contains(got, published{waiting.ID, a2a.TaskStateCanceled}) {
		t.Errorf("published %v, want the waiting task canceled", got)
	}
}

// TestCancel_RequestOnEndedTaskIsIgnored confirms a request recorded for a task that already ended, as a CancelTask racing with the task's end does, makes no salvage pass claim the session.
func TestCancel_RequestOnEndedTaskIsIgnored(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	ctx := context.Background()
	done, err := sendInContext(t, h, "one")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.sessions.store.RequestCancel(ctx, done.ID, "ctx-1"); err != nil {
		t.Fatal(err)
	}
	if sessions, err := h.sessions.store.ListReleasedCancellations(ctx); err != nil || len(sessions) != 0 {
		t.Errorf("released sessions = %v, %v, want none for a request on an ended task", sessions, err)
	}
	if got, err := storedTask(ctx, h, done.ID); err != nil || got.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task = %+v, %v, want it still completed", got, err)
	}
}

// TestCancel_CallerThatStopsWaitingKeepsRequest confirms a CancelTask whose caller stops waiting returns the caller's context error, while the cancellation still goes on, as a2a-go's server does.
func TestCancel_CallerThatStopsWaitingKeepsRequest(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// Another holder keeps the session, so nothing serves the request while the caller waits.
	if claimed, err := h.sessions.store.ClaimSession(ctx, "ctx-1", "pod-1", "uid-1"); err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if task, err := h.CancelTask(waitCtx, &a2a.CancelTaskRequest{ID: waiting.ID}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CancelTask that stops waiting = %+v, %v, want the context's error", task, err)
	}
	if task, err := h.sessions.store.SessionTask(ctx, waiting.ID); err != nil || !task.cancelRequested {
		t.Fatalf("task after the caller stopped waiting = %+v, %v, want its request kept", task, err)
	}

	releaseRow(t, h.sessions.store, "ctx-1")
	// A release wakes this process's cancellation loop too, so either pass may be the one that serves the request, and what follows checks that it was served.
	if _, err := h.sessions.ServeCancellations(ctx, h.tasks()); err != nil {
		t.Fatalf("ServeCancellations: %v", err)
	}
	pollCancelServed(t, h, "ctx-1", waiting.ID)
	if got, err := storedTask(ctx, h, waiting.ID); err != nil || got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task after the holder released the session = %+v, %v, want canceled", got, err)
	}
}

// TestCancel_WaitsForThePublishedEnd confirms CancelTask returns only once the task store holds the canceled task, since a client such as kagent's gateway answers from the store.
func TestCancel_WaitsForThePublishedEnd(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	pub.setPublishErr(errors.New("task store is down"))
	canceled := cancelInBackground(h, waiting.ID)
	pollUntil(t, func() (bool, string) {
		got, err := derivedState(context.Background(), h.sessions.store, h.sessions.relayer.Log, waiting.ID, "a")
		return err == nil && got == a2a.TaskStateCanceled, fmt.Sprintf("task = %+v, %v, want the end recorded", got, err)
	})
	select {
	case r := <-canceled:
		t.Fatalf("CancelTask = %+v, %v before the store took the end, want it to wait", r.task, r.err)
	case <-time.After(3 * cancelPollInterval):
	}

	pub.setPublishErr(nil)
	// The holder released the session once its task ended, so the task store sync publishes the end.
	pollOwnerPod(t, h.sessions.store, "ctx-1", "")
	if n, err := h.sessions.SyncTaskStore(context.Background(), h.tasks()); err != nil || n != 1 {
		t.Fatalf("SyncTaskStore = %d, %v, want the session", n, err)
	}
	if r := awaitCancel(t, canceled); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("CancelTask once the store took the end = %+v, %v, want canceled", r.task, r.err)
	}
	if got := pub.snapshot(); !slices.Contains(got, published{waiting.ID, a2a.TaskStateCanceled}) {
		t.Errorf("published %v, want the task canceled", got)
	}
	pollPublished(t, h, "ctx-1", waiting.ID)
}

// cancelingAgent is agent "a", whose task waits for input on "wait" and completes otherwise, and whose cancellation calls b to undo its work before it reports the task canceled.
// It counts the cancellations it got in cancels.
func cancelingAgent(cancels *int) *relaytest.FakeDeleterHarness {
	return &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		switch {
		case in.Cancel:
			*cancels++
			return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("undo")), Type: hop.DataTypeMessage}}, nil
		case in.From == "b":
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, "undone"), nil
		case relaytest.TextOf(relaytest.InMessage(in)) == "wait":
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting"), nil
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "echo:"+relaytest.TextOf(relaytest.InMessage(in))), nil
	}}}
}

// TestCancel_WaitingTaskRunsCancel confirms canceling a task that waits for input gives its first agent the handler as a turn, as a2a-go's server calls AgentExecutor.Cancel, and delivers the calls of that turn as usual.
func TestCancel_WaitingTaskRunsCancel(t *testing.T) {
	var cancels int
	b := calleeAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": cancelingAgent(&cancels), "b": b})
	waiting, err := sendInContext(t, h, "wait")
	if err != nil || waiting.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("task = %+v, %v, want it waiting for input", waiting, err)
	}
	canceled, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: waiting.ID})
	if err != nil || canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled", canceled, err)
	}
	pollCancelServed(t, h, "ctx-1", waiting.ID)
	if cancels != 1 || len(b.Starts) != 1 {
		t.Errorf("a got %d cancellations and b started %v, want one cancellation whose compensation reached b", cancels, b.Starts)
	}
	if !slices.Equal(storedInputs(t, h, canceled.ID), []string{"wait"}) || relaytest.TextOf(canceled.Status.Message) != "undone" {
		t.Errorf("canceled task = inputs %v and status message %q, want its input, ending with the cancellation's answer", storedInputs(t, h, canceled.ID), relaytest.TextOf(canceled.Status.Message))
	}
	assertNextTaskRuns(t, h, waiting.ID, "wait")
}

// TestCancel_MaxCancellationTurnZeroSkipsCancel confirms --max-cancellation-turn=0 ends a waiting task canceled without giving its first agent the cancellation.
func TestCancel_MaxCancellationTurnZeroSkipsCancel(t *testing.T) {
	withMaxCancellationTurn(t, 0)
	var cancels int
	h := newTestHandler(t, map[string]harness.Harness{"a": cancelingAgent(&cancels), "b": calleeAgent()})
	waiting, err := sendInContext(t, h, "wait")
	if err != nil {
		t.Fatal(err)
	}
	if canceled, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: waiting.ID}); err != nil || canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled", canceled, err)
	}
	pollCancelServed(t, h, "ctx-1", waiting.ID)
	if cancels != 0 {
		t.Errorf("a got %d cancellations, want none", cancels)
	}
}

// runningFirstTurn starts task "work" of context ctx-1 with first agent a and cancels it during a's first turn, whose replies answer builds.
// It counts a's handler turns in cancels and returns the task's ID once it ended canceled.
func runningFirstTurn(t *testing.T, answer func(in *hop.Envelope) *hop.Envelope, cancels *int, others map[string]harness.Harness) (*serverRequestHandler, a2a.TaskID) {
	t.Helper()
	started, release := make(chan struct{}, 1), make(chan struct{})
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		switch {
		case in.Cancel:
			*cancels++
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, "handled"), nil
		case in.From == relay.CheckpointdIdentity:
			started <- struct{}{}
			<-release
		}
		return answer(in), nil
	}}}
	agents := map[string]harness.Harness{"a": a}
	for id, agent := range others {
		agents[id] = agent
	}
	h := newTestHandler(t, agents)
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
	msg.ContextID = "ctx-1"
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg}); err != nil {
			t.Errorf("the canceled task's send = %v, want its result", err)
		}
	}()
	<-started
	sess, err := h.sessions.store.GetSession(context.Background(), "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	taskID := a2a.TaskID(sess.taskID)
	done := cancelInBackground(h, taskID)
	pollCancelRequested(t, h, taskID)
	close(release)
	if r := awaitCancel(t, done); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask = %+v, %v, want canceled", r.task, r.err)
	}
	<-sent
	pollCancelServed(t, h, "ctx-1", taskID)
	return h, taskID
}

// TestCancel_FirstTurnAnswerRunsHandler confirms a cancellation during a task's first turn runs the handler when that turn answers input-required, although nothing recorded the task yet.
func TestCancel_FirstTurnAnswerRunsHandler(t *testing.T) {
	var cancels int
	runningFirstTurn(t, func(in *hop.Envelope) *hop.Envelope {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting")
	}, &cancels, nil)
	if cancels != 1 {
		t.Errorf("a got %d cancellations, want 1", cancels)
	}
}

// compensatingAgent answers runningFirstTurn by claiming the task, calling b, and answering b's reply with final in state.
func compensatingAgent(state a2a.TaskState, order *[]string) func(in *hop.Envelope) *hop.Envelope {
	claimed := new(a2a.TaskID)
	return func(in *hop.Envelope) *hop.Envelope {
		switch in.From {
		case relay.CheckpointdIdentity:
			*claimed = in.TaskID
			reply := relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "work")
			reply.Correlation = in.StepID
			return reply
		case "a":
			return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}
		}
		*order = append(*order, string(stateOf(in)))
		reply := relaytest.TaskReply(in, "a", "", state, "compensated")
		reply.Data.Task.ID = *claimed
		return reply
	}
}

// TestCancel_HandlerRunsAfterCompensation confirms a's handler runs once after a's compensation answered, whatever state that answer reports, and that the task then ends canceled with the handler's answer.
func TestCancel_HandlerRunsAfterCompensation(t *testing.T) {
	for _, state := range []a2a.TaskState{a2a.TaskStateCompleted, a2a.TaskStateCanceled, a2a.TaskStateInputRequired} {
		t.Run(string(state), func(t *testing.T) {
			var cancels int
			var order []string
			b := calleeAgent()
			h, taskID := runningFirstTurn(t, compensatingAgent(state, &order), &cancels, map[string]harness.Harness{"b": b})
			if cancels != 1 || !slices.Equal(order, []string{string(a2a.TaskStateCanceled)}) || len(b.Starts) != 0 {
				t.Errorf("a got %d handler turns and answers %v, and b started %v, want one handler turn after the canceled answer", cancels, order, b.Starts)
			}
			got, err := storedTask(context.Background(), h, taskID)
			if err != nil || got.Status.State != a2a.TaskStateCanceled || relaytest.TextOf(got.Status.Message) != "handled" {
				t.Errorf("task = %+v, %v, want it canceled with the handler's answer", got, err)
			}
		})
	}
}

// TestCancel_UnclaimedTaskSkipsHandler confirms a first agent that never replied with its task gets no handler turn, since it has nothing to cancel.
func TestCancel_UnclaimedTaskSkipsHandler(t *testing.T) {
	var cancels int
	h, taskID := runningFirstTurn(t, func(in *hop.Envelope) *hop.Envelope {
		if in.From == "b" {
			reply := relaytest.ReplyFrom(in, "a", "", "bye")
			return reply
		}
		return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}
	}, &cancels, map[string]harness.Harness{"b": calleeAgent()})
	if cancels != 0 {
		t.Errorf("a got %d handler turns, want none", cancels)
	}
	if got, err := storedTask(context.Background(), h, taskID); err != nil || got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task = %+v, %v, want canceled", got, err)
	}
}

// TestCancel_MaxCancellationTurnSkipsHandler confirms a compensation that used up --max-cancellation-turn rewinds the session without the handler, which counts as a turn like any other.
func TestCancel_MaxCancellationTurnSkipsHandler(t *testing.T) {
	for _, tc := range []struct{ limit, wantCancels int }{{1, 0}, {2, 1}} {
		t.Run(fmt.Sprintf("limit %d", tc.limit), func(t *testing.T) {
			withMaxCancellationTurn(t, tc.limit)
			var cancels int
			var order []string
			runningFirstTurn(t, compensatingAgent(a2a.TaskStateCompleted, &order), &cancels, map[string]harness.Harness{"b": calleeAgent()})
			if cancels != tc.wantCancels {
				t.Errorf("a got %d handler turns, want %d", cancels, tc.wantCancels)
			}
		})
	}
}

// TestServerRequestHandler_SendMessage_ThenGetTask_ReachesCompleted confirms
// SendMessage blocks and returns the task's real final state directly for
// an agent that finishes quickly, not an immediate "submitted" placeholder.
func TestServerRequestHandler_SendMessage_ThenGetTask_ReachesCompleted(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+relaytest.TextOf(relaytest.InMessage(in)))
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", result)
	}
	if task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("Status.State = %q, want %q", task.Status.State, a2a.TaskStateCompleted)
	}
	// The task store was given only the client's original message.
	if got := storedInputs(t, h, task.ID); !slices.Equal(got, []string{"seed"}) {
		t.Errorf("inputs = %v, want only seed", got)
	}
	if got, want := relaytest.TextOf(task.Status.Message), "done:seed"; got != want {
		t.Errorf("final reply text = %q, want %q", got, want)
	}

	// GetTask afterward must agree.
	final := pollTask(t, h, task.ID, a2a.TaskStateCompleted)
	if got, want := relaytest.TextOf(final.Status.Message), "done:seed"; got != want {
		t.Errorf("GetTask final reply text = %q, want %q", got, want)
	}
}

// TestServerRequestHandler_MessageOnlyTaskTakesNothing confirms an exchange whose first agent answered with a plain message has no task, so a follow-up to its task ID is refused and canceling it finds no task, as a2a-go answers.
func TestServerRequestHandler_MessageOnlyTaskTakesNothing(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "a", "", "Direct message response"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	ctx := context.Background()
	result, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if msg, ok := result.(*a2a.Message); !ok || relaytest.TextOf(msg) != "Direct message response" {
		t.Fatalf("SendMessage result = %+v, want the agent's message", result)
	}
	sessions, err := store.ListSessions(ctx)
	if err != nil || len(sessions) != 1 {
		t.Fatalf("sessions = %v, %v, want the one the message made", sessions, err)
	}
	var row *sessionRow
	for id := range sessions {
		if row, err = store.GetSession(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	followUp := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("more"))
	followUp.ContextID, followUp.TaskID = row.id, a2a.TaskID(row.taskID)
	if _, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: followUp}); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Errorf("a follow-up to the message-only task = %v, want it refused", err)
	}
	if _, err := h.CancelTask(ctx, &a2a.CancelTaskRequest{ID: a2a.TaskID(row.taskID)}); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("canceling the message-only task = %v, want no task found", err)
	}
}

// TestServerRequestHandler_SendMessage_WaitsForFullChainByDefault confirms
// SendMessage blocks past an intermediate self-continuation hop (Working)
// and returns the eventual terminal state instead, when the caller never
// sets ReturnImmediately.
func TestServerRequestHandler_SendMessage_WaitsForFullChainByDefault(t *testing.T) {
	var calls int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		if calls == 1 {
			return relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "still working"), nil
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed")),
	}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", result)
	}
	if task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("Status.State = %q, want %q (should wait for the whole chain when ReturnImmediately is unset)", task.Status.State, a2a.TaskStateCompleted)
	}
}

// TestServerRequestHandler_SendMessage_ReturnImmediatelyAnswersOnceAccepted confirms a send with ReturnImmediately returns the task the task store accepted, as a2a-go returns its submitted task, while the agent's turns go on.
func TestServerRequestHandler_SendMessage_ReturnImmediatelyAnswersOnceAccepted(t *testing.T) {
	unblockSecondHop := make(chan struct{})
	var calls int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		if calls == 1 {
			return relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "still working"), nil
		}
		<-unblockSecondHop
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed")),
		Config:  &a2a.SendMessageConfig{ReturnImmediately: true},
	}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", result)
	}
	if task.Status.State != a2a.TaskStateSubmitted {
		t.Errorf("Status.State = %q, want %q, since the agent's turns go on after the store accepted the task", task.Status.State, a2a.TaskStateSubmitted)
	}

	close(unblockSecondHop)
	final := pollTask(t, h, task.ID, a2a.TaskStateCompleted)
	// "done" is the current status message; "still working" (now
	// superseded) ends up in History instead.
	if got, want := relaytest.TextOf(final.Status.Message), "done"; got != want {
		t.Errorf("final reply text = %q, want %q", got, want)
	}
}

// TestServerRequestHandler_SendMessage_HandoffNotInHistory confirms
// the task keeps a private sub-call "a" makes to another agent -- the
// same shape harness.WithTransport's own nested calls produce -- out of
// the external caller's own History/Status entirely. The external caller
// only ever addressed "a"; it never had a card for "b" and shouldn't see
// "b"'s own reply text as if it were part of that conversation.
func TestServerRequestHandler_SendMessage_HandoffNotInHistory(t *testing.T) {
	var aCalls int
	var assigned a2a.TaskID
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		aCalls++
		if aCalls == 1 {
			assigned = in.TaskID
			return relaytest.ReplyFrom(in, "a", "b", "ask-b:"+relaytest.TextOf(relaytest.InMessage(in))), nil
		}
		// The real harness keeps the assigned ID from its invocation's spawn input.
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+relaytest.TextOf(relaytest.InMessage(in)))
		reply.Data.Task.ID = assigned
		return reply, nil
	}}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "b", "a", "b-answer"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a, "b": b})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", result)
	}
	if task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("Status.State = %q, want %q", task.Status.State, a2a.TaskStateCompleted)
	}
	// Just the seed message: "a"'s own private consultation of "b" ("a"'s
	// own hand-off message and "b"'s own reply, neither ever addressed to
	// the external caller) never becomes part of this History.
	if got := storedInputs(t, h, task.ID); !slices.Equal(got, []string{"seed"}) {
		t.Errorf("inputs = %v, want only seed", got)
	}
	if got, want := relaytest.TextOf(task.Status.Message), "done:b-answer"; got != want {
		t.Errorf("final reply text = %q, want %q", got, want)
	}
}

// TestServerRequestHandler_SendMessage_Continuation confirms a2a's standard
// multi-turn pattern: SendMessage reaches InputRequired and genuinely
// pauses, then a follow-up SendMessage with the same TaskID delivers new
// input and drives the task to completion.
func TestServerRequestHandler_SendMessage_Continuation(t *testing.T) {
	var calls int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		if relaytest.TextOf(relaytest.InMessage(in)) == "please continue" {
			// Task-shaped, not a bare Message: "a" already claimed a Task on
			// its first turn (below), and a real agent (via NewAgentHarness's
			// own "established" check) can never revert to a bare Message
			// once it has -- see harness/agent.go.
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+relaytest.TextOf(relaytest.InMessage(in))), nil
		}
		// hop.To == "" (not self): a genuine pause hands control back to
		// checkpointd's external caller, unlike a self-addressed hop that
		// loops internally.
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "need more input")
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	paused := result.(*a2a.Task)
	taskID := paused.ID
	// A fast agent returns the real, already-paused state directly.
	if paused.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("initial Status.State = %q, want %q", paused.Status.State, a2a.TaskStateInputRequired)
	}
	// The task store was given just the seed message.
	if got := storedInputs(t, h, taskID); !slices.Equal(got, []string{"seed"}) {
		t.Fatalf("inputs after first turn = %v, want only seed", got)
	}

	// Confirm it's genuinely paused: no active goroutine, so a second
	// continuation attempt right now must not collide with anything.
	followUp := &a2a.SendMessageRequest{Message: &a2a.Message{
		ID:     "follow-up-1",
		Role:   a2a.MessageRoleUser,
		Parts:  a2a.ContentParts{a2a.NewTextPart("please continue")},
		TaskID: taskID,
	}}
	result2, err := h.SendMessage(context.Background(), followUp)
	if err != nil {
		t.Fatalf("SendMessage (continuation): %v", err)
	}
	final := result2.(*a2a.Task)
	if final.Status.State != a2a.TaskStateCompleted {
		t.Errorf("continuation's Status.State = %q, want %q", final.Status.State, a2a.TaskStateCompleted)
	}
	// The task store was given both client messages, and the agent's reply is the current status.
	if got := storedInputs(t, h, taskID); !slices.Equal(got, []string{"seed", "please continue"}) {
		t.Fatalf("inputs after continuation = %v, want seed and please continue", got)
	}
	if got, want := relaytest.TextOf(final.Status.Message), "done:please continue"; got != want {
		t.Errorf("final reply text = %q, want %q", got, want)
	}
	if calls != 2 {
		t.Errorf("harness called %d times, want 2 (one per turn)", calls)
	}
}

// TestServerRequestHandler_MessageAfterTaskFailsTask confirms a plain message answering a task the agent already replied with fails the task, as a2a-go fails it, since a2a allows a plain message only before a task exists.
// The follow-up's send is answered with the failed task, which GetTask also reads.
func TestServerRequestHandler_MessageAfterTaskFailsTask(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if relaytest.TextOf(relaytest.InMessage(in)) == "please continue" {
			return relaytest.ReplyFrom(in, "a", "", "done:"+relaytest.TextOf(relaytest.InMessage(in))), nil
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "need more input"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	paused := result.(*a2a.Task)

	followUp := &a2a.SendMessageRequest{Message: &a2a.Message{
		ID:     "follow-up-1",
		Role:   a2a.MessageRoleUser,
		Parts:  a2a.ContentParts{a2a.NewTextPart("please continue")},
		TaskID: paused.ID,
	}}
	result, err = h.SendMessage(context.Background(), followUp)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if task, ok := result.(*a2a.Task); !ok || task.Status.State != a2a.TaskStateFailed {
		t.Fatalf("SendMessage = %+v, want the failed task, since the agent answered its task with a plain message", result)
	}
	if task, err := storedTask(context.Background(), h, paused.ID); err != nil || task.Status.State != a2a.TaskStateFailed {
		t.Fatalf("GetTask = %+v, %v, want the failed task", task, err)
	}
}

// TestAwait_SessionReleasedBeforeReturn confirms a request that got its answer can continue the session at once, since its holder answers only after it released the session and left the active ones.
func TestAwait_SessionReleasedBeforeReturn(t *testing.T) {
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": echoAgent()})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-1", "uid-1"), recorder: &recordingRecorder{}}
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "pod-1", "uid-1", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	taskID, reply, err := h.sessions.drive(context.Background(), s.id, op{kind: opTakeOver, tasks: h.tasks(), ownerUID: "uid-1"})
	if err != nil {
		t.Fatalf("drive = %v, want the session driven", err)
	}
	if _, err := h.sessions.answer(ctx, s.id, taskID, reply, "a", h.tasks(), false); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if h.sessions.isActive(s.id) {
		t.Fatal("the request got its answer while the holder still held the session")
	}
	if row, err := store.GetSession(ctx, s.id); err != nil || row.ownerPod != "" {
		t.Fatalf("session after await = %+v, %v, want it released", row, err)
	}
}

// TestServerRequestHandler_GetTask_OtherAgentSelfContinuationExcluded confirms only the task's first agent gives the task its status.
// Another agent's self-continuation in the same session, such as a callee's own multi-turn loop, never reaches the task store.
func TestServerRequestHandler_GetTask_OtherAgentSelfContinuationExcluded(t *testing.T) {
	c, el, store := newTestServerController(t, nil)
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed")
	s, err := newServerSession(ctx, store, el, "a", "pod-1", "uid-1", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	aActorID := relay.ActorID(s.id, "a")

	appendEvent := func(actorID string, env *hop.Envelope) {
		t.Helper()
		b, err := json.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: actorID, SessionId: s.id, Steps: []*proto.Step{relaytest.TextStep(string(b))}}); err != nil {
			t.Fatal(err)
		}
	}

	// "a" self-continues once, establishing its own task.
	waiting := relaytest.TaskReply(bootstrap, "a", "a", a2a.TaskStateInputRequired, "a waiting")
	appendEvent(aActorID, waiting)
	taskID := a2a.TaskID(s.taskID)

	// "b" -- some other agent sharing this same session (e.g. a private
	// sub-call "a" made) -- has its own, completely unrelated
	// self-continuation. Must never leak into "a"'s own assembled task.
	bActorID := relay.ActorID(s.id, "b")
	bSelf := relaytest.TaskReply(nil, "b", "b", a2a.TaskStateWorking, "b's own internal progress")
	appendEvent(bActorID, bSelf)

	// "a" completes.
	final := relaytest.TaskReply(waiting, "a", "", a2a.TaskStateCompleted, "a is done")
	// A real harness keeps the agent's task, and this reply is logged without one.
	final.Data.Task.ID = bootstrap.TaskID
	appendEvent(aActorID, final)
	// The holder publishes the task's stopping status when it settles the session.
	if err := s.ss.settle(ctx, s.sessionRow, s.tasks, false); err != nil {
		t.Fatal(err)
	}

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: s.tasks}
	task, err := storedTask(ctx, h, taskID)
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got, want := relaytest.TextOf(task.Status.Message), "a is done"; got != want {
		t.Errorf("Status.Message = %q, want %q", got, want)
	}
}

// TestServerRequestHandler_SendMessage_InfersContextIDOnContinuation
// (regression test for CORE-MULTI-005) confirms a follow-up continuation
// that omits ContextID gets the task's existing, agent-assigned ContextID
// back, not an empty string. fakeHarness sets ContextID explicitly on
// "a"'s first reply to simulate what a2a-go's own canonical constructors
// do for a real agent's first Task-shaped claim.
func TestServerRequestHandler_SendMessage_InfersContextIDOnContinuation(t *testing.T) {
	const generatedContextID = "agent-generated-ctx-1"
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if relaytest.TextOf(relaytest.InMessage(in)) == "please continue" {
			reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+relaytest.TextOf(relaytest.InMessage(in)))
			reply.Data.Task.ContextID = generatedContextID
			return reply, nil
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "need more input")
		reply.Data.Task.ContextID = generatedContextID
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}
	result, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	paused := result.(*a2a.Task)
	if paused.ContextID == "" {
		t.Fatalf("initial Task.ContextID is empty, want a generated id")
	}

	// The follow-up omits ContextID, matching a real client that only knows
	// the TaskID.
	followUp := &a2a.SendMessageRequest{Message: &a2a.Message{
		ID:     "follow-up-1",
		Role:   a2a.MessageRoleUser,
		Parts:  a2a.ContentParts{a2a.NewTextPart("please continue")},
		TaskID: paused.ID,
	}}
	result2, err := h.SendMessage(context.Background(), followUp)
	if err != nil {
		t.Fatalf("SendMessage (continuation): %v", err)
	}
	final := result2.(*a2a.Task)
	if final.ContextID != paused.ContextID {
		t.Errorf("continuation's Task.ContextID = %q, want the inferred %q", final.ContextID, paused.ContextID)
	}
}

// TestServerRequestHandler_SendMessage_RejectsConcurrentContinuation
// confirms mutual exclusion: a continuation attempt while a goroutine is
// still actively driving the same task is rejected, not raced. The
// harness's first turn reports Working to get a real taskID, and the relay
// loop's own automatic second turn provides the in-flight goroutine this
// test races a continuation against.
func TestServerRequestHandler_SendMessage_RejectsConcurrentContinuation(t *testing.T) {
	entered := make(chan string, 1)
	release := make(chan struct{})
	var calls int
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		if calls == 1 {
			reply := relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "still working")
			return reply, nil
		}
		entered <- relaytest.TextOf(relaytest.InMessage(in))
		<-release
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done:"+relaytest.TextOf(relaytest.InMessage(in))) // a real Task: this test is about mutual exclusion, not isMessageOnlyTask
		return reply, nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &recordingRecorder{}}
	req := &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed")),
		// ReturnImmediately: this test needs the session's background
		// goroutine to still be actively relaying (the second turn, blocked
		// on <-release below) once SendMessage itself has returned.
		Config: &a2a.SendMessageConfig{ReturnImmediately: true},
	}
	res, err := h.SendMessage(context.Background(), req)
	if err != nil {
		t.Fatalf("SendMessage (first turn): %v", err)
	}
	task, ok := res.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", res)
	}
	taskID := task.ID

	select {
	case text := <-entered:
		if text != "still working" {
			t.Fatalf("second turn entered with text %q, want %q", text, "still working")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("harness's automatic second turn was never entered")
	}

	// The session's background goroutine is now blocked inside the harness
	// call.
	followUp := &a2a.SendMessageRequest{Message: &a2a.Message{
		ID:     "follow-up-1",
		Role:   a2a.MessageRoleUser,
		Parts:  a2a.ContentParts{a2a.NewTextPart("too soon")},
		TaskID: taskID,
	}}
	if _, err := h.SendMessage(context.Background(), followUp); err == nil {
		t.Error("SendMessage against an actively-relaying task: got nil error, want a rejection")
	}

	close(release)
	pollTask(t, h, taskID, a2a.TaskStateCompleted)
}

func TestServerRequestHandler_GetTask_UnknownIDNotFound(t *testing.T) {
	_, _, store := newTestServerController(t, nil)
	h := &serverRequestHandler{agent: "a", sessions: testSessions(nil, nil, store, "", ""), recorder: &recordingRecorder{}}
	if _, err := storedTask(context.Background(), h, "bogus"); err == nil {
		t.Error("GetTask for an unknown id: got nil error, want a2a.ErrTaskNotFound")
	}
}

func TestServerRequestHandler_CancelTask_UnknownIDNotFound(t *testing.T) {
	_, el, store := newTestServerController(t, nil)
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, nil, el, store, "", ""), recorder: &recordingRecorder{}}
	if _, err := h.CancelTask(context.Background(), &a2a.CancelTaskRequest{ID: "unknown-task"}); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("CancelTask for an unknown task: err = %v, want a2a.ErrTaskNotFound", err)
	}
}

// TestServerRequestHandler_CancelTask_PausedTaskSucceeds (CORE-CANCEL-001)
// confirms a paused task (e.g. InputRequired, no goroutine driving it) is
// directly marked canceled, not met with a blanket ErrTaskNotCancelable.
func TestServerRequestHandler_CancelTask_PausedTaskSucceeds(t *testing.T) {
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": echoAgent()})
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed")
	bootstrap.Data.Message.ContextID = "ctx-1"
	// "" podName: this test simulates a session already paused with no
	// goroutine active, which in real operation means owner_pod has
	// already been released back to "" -- see awaitOrSubmit's release defer.
	s, err := newServerSession(ctx, store, el, "a", "", "", bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	actorID := relay.ActorID(s.id, "a")
	// Simulate a paused (InputRequired) state: a logged, non-terminal reply
	// with no goroutine active.
	reply := relaytest.TaskReply(bootstrap, "a", "", a2a.TaskStateInputRequired, "waiting")
	b, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: actorID, SessionId: s.id, Steps: []*proto.Step{relaytest.TextStep(string(b))}, State: proto.State_STATE_COMPLETED}); err != nil {
		t.Fatal(err)
	}
	taskID := a2a.TaskID(s.taskID)

	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-0", "uid-0"), recorder: &recordingRecorder{}}
	// CancelTask waits until a salvage pass serves the request, which this handler's own replica never wakes.
	canceled := cancelInBackground(h, taskID)
	pollCancelRequested(t, h, taskID)
	// A release wakes this process's cancellation loop too, so either pass may be the one that serves the request, and what follows checks that it was served.
	if _, err := h.sessions.ServeCancellations(ctx, h.tasks()); err != nil {
		t.Fatalf("ServeCancellations: %v", err)
	}
	if r := awaitCancel(t, canceled); r.err != nil || r.task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask for a paused task = %+v, %v, want canceled", r.task, r.err)
	}
	pollCancelServed(t, h, s.id, taskID)

	// A second cancel of the canceled task returns it, since a cancellation is idempotent.
	if task, err := h.CancelTask(ctx, &a2a.CancelTaskRequest{ID: taskID}); err != nil || task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("CancelTask on an already-canceled task = %+v, %v, want it canceled", task, err)
	}

	// The session stays for the context's next task, and the relay loop the salvage pass started releases it.
	pollOwnerPod(t, store, s.id, "")
	pollSessionState(t, store, s.id, sessionStateRunning)
}

// TestServerRequestHandler_PinnedRevisionRunsFirstAgent confirms a session kagent pinned to a revision runs its first agent's actor on that revision's harness for every task, while a callee runs on its own.
func TestServerRequestHandler_PinnedRevisionRunsFirstAgent(t *testing.T) {
	const revision = "abcdefabcdef0000000000000000000000000000000000000000000000000000"
	latest, pinned := echoAgent(), echoAgent()
	h := newTestHandler(t, map[string]harness.Harness{"a": latest, "a@abcdefabcdef": pinned})
	// kagent's gateway names the Session's revision on every call it forwards.
	ctx, _ := a2asrv.NewCallContext(context.Background(), a2asrv.NewServiceParams(map[string][]string{"X-Kagent-Revision": {revision}}))
	for _, text := range []string{"one", "two"} {
		msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
		msg.ContextID = "ctx-1"
		if _, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}); err != nil {
			t.Fatalf("SendMessage(%s): %v", text, err)
		}
	}
	actor := relay.ActorID("ctx-1", "a")
	if got := pinned.FakeHarness.StartedFor(actor); got != 2 {
		t.Errorf("pinned revision's harness ran %d turns, want both tasks' turns", got)
	}
	if got := latest.FakeHarness.StartedFor(actor); got != 0 {
		t.Errorf("the agent's latest harness ran %d turns, want none", got)
	}
	events, err := h.sessions.relayer.Log.Events(context.Background(), actor)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range events {
		if ev.AgentId != "" && ev.AgentId != "a@abcdefabcdef" {
			t.Errorf("an event of the first agent's actor names harness %q, want the pinned revision's", ev.AgentId)
		}
	}
}

// occupy records a placeholder holder of session id in ss's active sessions, as a holder of this process does, and returns how to remove it.
func occupy(ss *SessionsManager, id string) (release func(), ok bool) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if _, busy := ss.active[id]; busy {
		return nil, false
	}
	ss.active[id] = nil
	var once sync.Once
	return func() {
		once.Do(func() {
			ss.mu.Lock()
			delete(ss.active, id)
			ss.mu.Unlock()
		})
	}, true
}

// TestNames_OnlyInTheirPlace confirms each guarded name of the package appears only in the functions that may use it.
func TestNames_OnlyInTheirPlace(t *testing.T) {
	guarded := []struct {
		name string
		in   []string
		why  string
	}{
		{"DeleteActors", []string{"settle"}, "a TERMINATING session is torn down only when its holder settles it"},
		{"syncTasks", []string{"settle"}, "every publish happens when the holder lets the session go"},
		{"isSessionAlive", []string{"attempts", "isSessionAlive"}, "the relay checks the session only at its own fixed points"},
		{"AppendRecord", nil, "only the relay writes the event log, and AppendRecord is exported for tests that simulate a crashed relay"},
	}
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			for _, g := range guarded {
				if id.Name == g.name && !slices.Contains(g.in, fn.Name.Name) {
					t.Errorf("%s: %s uses %s, which only %v may, since %s", fset.Position(id.Pos()), fn.Name.Name, g.name, g.in, g.why)
				}
			}
			return true
		})
	})
}

// TestRun_TakesNoCode confirms run and drive take no function, so no caller can change how a holder runs and retries.
func TestRun_TakesNoCode(t *testing.T) {
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		if fn.Name.Name != "drive" && fn.Name.Name != "attempts" && fn.Name.Name != "await" {
			return
		}
		for _, field := range fn.Type.Params.List {
			if _, isFunc := field.Type.(*ast.FuncType); isFunc {
				t.Errorf("%s: %s takes a function, which lets a caller change how the holder runs", fset.Position(field.Pos()), fn.Name.Name)
			}
		}
	})
}

// errLostReply is what a lostReplyConnector returns for a write it applied.
var errLostReply = errors.New("the database's reply was lost")

// lostReplyConnector opens SQLite connections that apply each armed statement or commit and then return errLostReply, as a database whose reply never arrived does.
type lostReplyConnector struct {
	dsn string
	mu  sync.Mutex
	// armed is the prefix of each statement, or "commit", whose next run loses its reply.
	armed []string
}

// lose reports whether query is armed, and disarms it.
func (c *lostReplyConnector) lose(query string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, prefix := range c.armed {
		if strings.HasPrefix(query, prefix) {
			c.armed = slices.Delete(c.armed, i, i+1)
			return true
		}
	}
	return false
}

func (c *lostReplyConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := (&sqlite.Driver{}).Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &lostReplyConn{Conn: conn, c: c}, nil
}

func (c *lostReplyConnector) Driver() driver.Driver { return &sqlite.Driver{} }

type lostReplyConn struct {
	driver.Conn
	c *lostReplyConnector
}

func (c *lostReplyConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	res, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	if err == nil && c.c.lose(strings.Join(strings.Fields(query), " ")) {
		return nil, errLostReply
	}
	return res, err
}

func (c *lostReplyConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *lostReplyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &lostReplyTx{Tx: tx, c: c.c}, nil
}

type lostReplyTx struct {
	driver.Tx
	c *lostReplyConnector
}

func (t *lostReplyTx) Commit() error {
	err := t.Tx.Commit()
	if err == nil && t.c.lose("commit") {
		return errLostReply
	}
	return err
}

// TestClaim_SettlesWritesWhoseReplyWasLost confirms a holder whose claim write, session creation or next task took effect without a reply finds out from the row and drives the request to its answer.
func TestClaim_SettlesWritesWhoseReplyWasLost(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	el, err := eventlog.OpenSQLiteEventLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { el.Close() })
	conn := &lostReplyConnector{dsn: path + "?_pragma=busy_timeout(10000)&_txlock=immediate"}
	db := sql.OpenDB(conn)
	t.Cleanup(func() { db.Close() })
	store, err := newSQLSessionStore(context.Background(), db, "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	reg := controller.NewRegistry()
	if err := reg.RegisterHarness("a", echoAgent()); err != nil {
		t.Fatal(err)
	}
	c, err := controller.New(context.Background(), controller.Config{Registry: reg, EventLogBuilder: func() (eventlog.EventLog, error) { return el, nil }})
	if err != nil {
		t.Fatal(err)
	}
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-0", "uid-0"), recorder: &recordingRecorder{}}

	// The session's creation commits without a reply.
	conn.armed = []string{"commit"}
	first, err := sendInContext(t, h, "first")
	if err != nil || first.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("first task = %+v, %v, want it completed", first, err)
	}
	pollOwnerPod(t, store, "ctx-1", "")

	// The claim and the next task's write both take effect without a reply.
	conn.mu.Lock()
	conn.armed = []string{"UPDATE checkpointd_sessions SET owner_pod", "commit"}
	conn.mu.Unlock()
	next, err := sendInContext(t, h, "next")
	if err != nil || next.Status.State != a2a.TaskStateCompleted || !slices.Equal(storedInputs(t, h, next.ID), []string{"next"}) {
		t.Fatalf("next task = %+v, %v, want it completed answering only next", next, err)
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if len(conn.armed) != 0 {
		t.Errorf("writes %v never ran, so the test lost no reply for them", conn.armed)
	}
}

// endAndServe ends session id through end, and runs the termination loop once end left the session to it, as this process's loop does when end wakes it.
func endAndServe(t *testing.T, ss *SessionsManager, tasks Recorder, id string, end func() (bool, error)) {
	t.Helper()
	ended, err := end()
	if err != nil {
		t.Fatalf("ending session %s: %v", id, err)
	}
	if !ended {
		if n, err := ss.ServeTerminations(context.Background(), tasks); err != nil || n != 1 {
			t.Fatalf("ServeTerminations = %d, %v, want session %s", n, err, id)
		}
	}
	pollSessionState(t, ss.store, id, sessionStateTerminated)
}

// isActive reports whether this process runs a holder of session id.
func (ss *SessionsManager) isActive(id string) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	_, active := ss.active[id]
	return active
}

// TestResume_WaitsForAnotherHolderBeforeTakingOver confirms a leftover session that another holder of this process has when Resume runs is still taken over once that holder ended.
func TestResume_WaitsForAnotherHolderBeforeTakingOver(t *testing.T) {
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	ctx := context.Background()
	s, err := newServerSession(ctx, store, el, "a", "pod-1", "old-uid", relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "seed"))
	if err != nil {
		t.Fatal(err)
	}
	ss := newTestSessions(t, c, el, store, "pod-1", "new-uid")
	// A request's holder has the session, and its claim would fail, since the earlier incarnation still owns the row.
	release, ok := occupy(ss, s.id)
	if !ok {
		t.Fatal("occupying the session failed")
	}
	if err := ss.Resume(ctx, &recordingRecorder{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if row, err := store.GetSession(ctx, s.id); err != nil || row.ownerUID != "old-uid" {
		t.Fatalf("session while another holder has it = %+v, %v, want it untouched", row, err)
	}
	release()
	pollTaskState(t, store, el, s.id, a2a.TaskStateCompleted)
	pollOwnerPod(t, store, s.id, "")
}

// TestRecordInput_SettlesByReadingTheRow confirms a follow-up message counts as recorded only once the row read back holds it, and as possibly recorded when a draining process can't read the row.
func TestRecordInput_SettlesByReadingTheRow(t *testing.T) {
	_, el, store := newTestServerController(t, nil)
	ss := testSessions(nil, el, store, "pod-0", "uid-0")
	ctx := context.Background()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("two"))

	// A row that doesn't exist takes no write, which reading it back shows.
	missing := &sessionRow{id: "ctx-missing", taskID: "task-1", ownerAgent: "a"}
	if _, err := ss.recordInput(ctx, missing, msg); err == nil || errors.Is(err, errMaybeRecorded) {
		t.Errorf("recordInput to a missing row = %v, want an error that it wasn't recorded", err)
	}

	// A recorded follow-up is read back unanswered.
	s, err := newServerSession(ctx, store, el, "a", "pod-0", "uid-0", relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "a", "one"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Admit(ctx, s.id, admissionAccepted, ""); err != nil {
		t.Fatal(err)
	}
	row, err := ss.recordInput(ctx, s.sessionRow, msg)
	if err != nil || relaytest.TextOf(row.message.Data.Message) != "two" || row.admission != "" {
		t.Errorf("recordInput = %+v, %v, want the row holding the unanswered follow-up", row, err)
	}

	// A draining process that can't read the row doesn't know.
	drained := testSessions(nil, el, &sqlSessionStore{db: openClosedDB(t)}, "pod-0", "uid-0")
	drained.StartDrain()
	if _, err := drained.recordInput(ctx, s.sessionRow, msg); !errors.Is(err, errMaybeRecorded) {
		t.Errorf("recordInput with a write a draining process can't settle = %v, want errMaybeRecorded", err)
	}
}

// openClosedDB returns a database whose session tables exist but which is closed, so every later call fails.
func openClosedDB(t *testing.T) *sql.DB {
	t.Helper()
	el, err := eventlog.OpenSQLiteEventLog(filepath.Join(t.TempDir(), "closed.db"))
	if err != nil {
		t.Fatal(err)
	}
	db, _, _ := eventlog.SQLDB(el)
	if _, err := newSQLSessionStore(context.Background(), db, "sqlite"); err != nil {
		t.Fatal(err)
	}
	el.Close()
	return db
}

// publishAsTask publishes task's status and artifacts to store, as the session publishes an agent's reply.
func publishAsTask(ctx context.Context, store interface {
	Publish(context.Context, string, string, *a2a.Message, *a2a.TaskStatusUpdateEvent, []*a2a.Artifact) error
}, sessionID, agent string, input *a2a.Message, task *a2a.Task) error {
	return store.Publish(ctx, sessionID, agent, input, &a2a.TaskStatusUpdateEvent{TaskID: task.ID, ContextID: task.ContextID, Status: task.Status, Metadata: task.Metadata}, task.Artifacts)
}

// flakyEventLog fails every call the relay loop makes while down is set, as a database outage does.
type flakyEventLog struct {
	eventlog.EventLog
	down atomic.Bool
	// skipReads lets this many session reads through while down is set.
	skipReads atomic.Int32
	failures  atomic.Int32
}

func (l *flakyEventLog) fail() error {
	l.failures.Add(1)
	return errors.New("the database is down")
}

func (l *flakyEventLog) Append(ctx context.Context, event *proto.StepEvent) (int64, error) {
	if l.down.Load() {
		return 0, l.fail()
	}
	return l.EventLog.Append(ctx, event)
}

func (l *flakyEventLog) Events(ctx context.Context, conversationID string) ([]*proto.StepEvent, error) {
	if l.down.Load() {
		return nil, l.fail()
	}
	return l.EventLog.Events(ctx, conversationID)
}

func (l *flakyEventLog) EventsBySessionID(ctx context.Context, sessionID string) ([]*proto.StepEvent, error) {
	if l.down.Load() && l.skipReads.Add(-1) < 0 {
		return nil, l.fail()
	}
	return l.EventLog.EventsBySessionID(ctx, sessionID)
}

// pollFailures waits until el failed a call, so an outage is known to have hit the session.
func pollFailures(t *testing.T, el *flakyEventLog) {
	t.Helper()
	pollUntil(t, func() (bool, string) { return el.failures.Load() > 0, "the outage never hit the session" })
}

// pollTaskEnd waits until the session's log reads task taskID as want and the session is released.
func pollTaskEnd(t *testing.T, h *serverRequestHandler, sessionID string, taskID a2a.TaskID, want a2a.TaskState) {
	t.Helper()
	pollReleased(t, h, sessionID, func(ctx context.Context) (bool, string) {
		state, _, err := logTaskState(h.sessions, ctx, taskID, h.agent)
		return err == nil && state == want, fmt.Sprintf("task = %s, %v, want %s", state, err, want)
	})
}

// callingAgent asks b once for help, and sets down while it does, so the outage starts as its turn ends.
func callingAgent(down *atomic.Bool) *relaytest.FakeDeleterHarness {
	var assigned a2a.TaskID
	return &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == relay.CheckpointdIdentity {
			assigned = in.TaskID
			down.Store(true)
			return &hop.Envelope{From: "a", To: "b", Correlation: "call-1", StepID: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done")
		reply.Data.Task.ID = assigned
		return reply, nil
	}}}
}

// TestHold_DatabaseOutageDuringRelayRetries confirms a relay loop stopped by an outage it cannot even record resumes once the outage ends.
func TestHold_DatabaseOutageDuringRelayRetries(t *testing.T) {
	flaky := &flakyEventLog{}
	b := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "b", "a", "helped"), nil
	}}}
	h := newTestHandler(t, map[string]harness.Harness{"a": callingAgent(&flaky.down), "b": b})
	flaky.EventLog = h.sessions.relayer.Log
	h.sessions.relayer.Log = flaky
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
	msg.ContextID = "ctx-1"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _, _ = h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}) }()
	pollFailures(t, flaky)
	flaky.down.Store(false)
	sess := pollSessionTask(t, h, "ctx-1")
	pollTaskEnd(t, h, "ctx-1", sess, a2a.TaskStateCompleted)
}

// pollSessionTask waits until session sessionID exists, and returns its current task.
func pollSessionTask(t *testing.T, h *serverRequestHandler, sessionID string) a2a.TaskID {
	t.Helper()
	var taskID a2a.TaskID
	pollUntil(t, func() (bool, string) {
		sess, err := h.sessions.store.GetSession(context.Background(), sessionID)
		if err != nil {
			return false, fmt.Sprintf("session %s: %v", sessionID, err)
		}
		taskID = a2a.TaskID(sess.taskID)
		return true, ""
	})
	return taskID
}

// TestHold_FailedStopRecordRetries confirms a stopping status whose record failed is recorded and published once the database recovers.
func TestHold_FailedStopRecordRetries(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := h.sessions.store.db.ExecContext(ctx, `CREATE TRIGGER mark_stopped_down BEFORE UPDATE OF published_step ON checkpointd_sessions
		BEGIN SELECT RAISE(ABORT, 'the database is down'); END`); err != nil {
		t.Fatal(err)
	}
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
	msg.ContextID = "ctx-1"
	go func() { _, _ = h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}) }()
	taskID := pollSessionTask(t, h, "ctx-1")
	time.Sleep(200 * time.Millisecond)
	if _, err := h.sessions.store.db.ExecContext(context.Background(), "DROP TRIGGER mark_stopped_down"); err != nil {
		t.Fatal(err)
	}
	pollTaskEnd(t, h, "ctx-1", taskID, a2a.TaskStateCompleted)
	if got := pub.snapshot(); !slices.Contains(got, published{taskID, a2a.TaskStateCompleted}) {
		t.Errorf("published %v, want the task completed", got)
	}
}

// TestHold_FailedAcceptOnResumeRetries confirms a resumed session delivers its task's first message once the outage that stopped it ends.
func TestHold_FailedAcceptOnResumeRetries(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	flaky := &flakyEventLog{EventLog: h.sessions.relayer.Log}
	h.sessions.relayer.Log = flaky
	ctx := context.Background()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
	msg.ContextID = "ctx-1"
	bootstrap := newBootstrap("a", msg)
	bootstrap.TaskID = a2a.NewTaskID()
	if err := h.sessions.store.CreateSession(ctx, "ctx-1", string(bootstrap.TaskID), "a", "", "pod-0", "uid-0", bootstrap); err != nil {
		t.Fatal(err)
	}
	// Loading the session passes, so the outage hits the steps after it.
	flaky.skipReads.Store(1)
	flaky.down.Store(true)
	resumeHeld(t, h.sessions, "ctx-1", h.tasks())
	pollFailures(t, flaky)
	time.Sleep(100 * time.Millisecond)
	flaky.down.Store(false)
	pollTaskEnd(t, h, "ctx-1", bootstrap.TaskID, a2a.TaskStateCompleted)
}

// TestReleaseSession confirms its owner releases a session whatever the session still has to do, since a loop picks up every request on a session nobody owns, and nobody else releases it.
func TestReleaseSession(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, store *sqlSessionStore, el eventlog.EventLog, taskID a2a.TaskID)
		want    bool
	}{
		{"nothing left", func(*testing.T, *sqlSessionStore, eventlog.EventLog, a2a.TaskID) {}, true},
		{"terminating", func(t *testing.T, store *sqlSessionStore, _ eventlog.EventLog, _ a2a.TaskID) {
			if _, err := store.MarkTerminating(ctx, "ctx-1"); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"terminated", func(t *testing.T, store *sqlSessionStore, _ eventlog.EventLog, _ a2a.TaskID) {
			if err := store.TerminateSession(ctx, "ctx-1"); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"open cancellation", func(t *testing.T, store *sqlSessionStore, _ eventlog.EventLog, taskID a2a.TaskID) {
			if err := store.RequestCancel(ctx, taskID, "ctx-1"); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"served cancellation", func(t *testing.T, store *sqlSessionStore, _ eventlog.EventLog, taskID a2a.TaskID) {
			if err := store.RequestCancel(ctx, taskID, "ctx-1"); err != nil {
				t.Fatal(err)
			}
			if err := store.MarkEnded(ctx, taskID, a2a.TaskStateCanceled); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"another owner", func(t *testing.T, store *sqlSessionStore, _ eventlog.EventLog, _ a2a.TaskID) {
			if ok, err := store.ClaimOrphanedSession(ctx, "ctx-1", "pod-1", "uid-1", "uid-0"); err != nil || !ok {
				t.Fatal(ok, err)
			}
		}, false},
		{"events the task store is behind on", func(t *testing.T, store *sqlSessionStore, el eventlog.EventLog, taskID a2a.TaskID) {
			if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: "actor", SessionId: "ctx-1"}); err != nil {
				t.Fatal(err)
			}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, el, store := newTestServerController(t, nil)
			taskID := a2a.NewTaskID()
			msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
			if err := store.CreateSession(ctx, "ctx-1", string(taskID), "a", "", "pod-0", "uid-0", newBootstrap("a", msg)); err != nil {
				t.Fatal(err)
			}
			tc.prepare(t, store, el, taskID)
			released, err := store.ReleaseSession(ctx, "ctx-1", "pod-0", "uid-0")
			if err != nil || released != tc.want {
				t.Fatalf("ReleaseSession = %v, %v, want %v", released, err, tc.want)
			}
			sess, err := store.GetSession(ctx, "ctx-1")
			if err != nil || (sess.ownerPod == "") != tc.want {
				t.Errorf("session = %+v, %v, want released %v", sess, err, tc.want)
			}
		})
	}
}

// TestHold_DrainLeavesRetryingSessionClaimed confirms a draining replica stops retrying without releasing, which leaves the session to the orphan salvage.
func TestHold_DrainLeavesRetryingSessionClaimed(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	// An event log that is down fails every attempt, so the holder waits to retry.
	flaky := &flakyEventLog{EventLog: h.sessions.relayer.Log}
	h.sessions.relayer.Log = flaky
	flaky.down.Store(true)
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
	msg.ContextID = "ctx-1"
	// The request is its holder, so it waits through the retries.
	answered := make(chan error, 1)
	go func() {
		_, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
		answered <- err
	}()
	pollFailures(t, flaky)
	h.sessions.StartDrain()
	select {
	case err := <-answered:
		// The holder stopped before any attempt returned, so the request has no answer, whatever it then fails to read.
		if err == nil {
			t.Error("SendMessage after the drain succeeded, want an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the retrying holder kept running after the drain started")
	}
	if n := h.sessions.Active(); n != 0 {
		t.Errorf("active holders after the drain = %d, want none", n)
	}
	if sess, err := h.sessions.store.GetSession(context.Background(), "ctx-1"); err != nil || sess.ownerPod != h.sessions.podName {
		t.Errorf("session after the drain = %+v, %v, want it still claimed by %s", sess, err, h.sessions.podName)
	}
}

// TestHold_EndSessionTearsDownThroughTheHolder confirms ending a session with a running turn stops only that turn, and the same holder tears the session down without ever releasing it unfinished.
func TestHold_EndSessionTearsDownThroughTheHolder(t *testing.T) {
	started := make(chan struct{}, 1)
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{RespondCtx: func(ctx context.Context, in *hop.Envelope) (*hop.Envelope, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}}}
	h := newTestHandler(t, map[string]harness.Harness{"a": a})
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
	msg.ContextID = "ctx-1"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _, _ = h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}) }()
	<-started

	// A session whose holder runs its teardown keeps its owner until it terminated.
	stop := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-stop:
				return
			default:
			}
			sess, err := h.sessions.store.GetSession(context.Background(), "ctx-1")
			if err == nil && sess.state == sessionStateTerminating && sess.ownerPod == "" {
				t.Errorf("session %+v is TERMINATING with no owner", sess)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	// End only stops the running turn, and the holder finishes the teardown.
	if _, err := h.EndContext(context.Background(), "ctx-1", "a"); err != nil {
		t.Fatalf("EndContext = %v", err)
	}
	pollSessionState(t, h.sessions.store, "ctx-1", sessionStateTerminated)
	close(stop)
	<-watched
	if !slices.Equal(a.Deleted, []string{relay.ActorID("ctx-1", "a")}) {
		t.Errorf("deleted actors %v, want the session's actor", a.Deleted)
	}
}

// setRecorderErr makes every later call of pub fail with err, or succeed when err is nil.
// errDispatchExpired is kagent's refusal of a send whose dispatch expired, which it wraps in ErrRejected as kagent.RemoteTaskStore does.
var errDispatchExpired = fmt.Errorf("%w: %w", errPublishRejected, status.Error(codes.FailedPrecondition, "dispatch expired"))

func setRecorderErr(pub *recordingRecorder, err error) {
	pub.mu.Lock()
	defer pub.mu.Unlock()
	pub.err = err
}

// TestReject_LostRecordAsksAgain confirms a rejection the database could not record leaves the task unanswered, so the holder asks the store again and records it once the database recovers.
func TestReject_LostRecordAsksAgain(t *testing.T) {
	pub := &recordingRecorder{err: errDispatchExpired}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	flaky := &flakyEventLog{EventLog: h.sessions.relayer.Log}
	h.sessions.relayer.Log = flaky
	flaky.down.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("rejected"))
	msg.ContextID = "ctx-1"
	if _, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}); err == nil {
		t.Fatal("a send the store rejected succeeded")
	}
	taskID := pollSessionTask(t, h, "ctx-1")
	flaky.down.Store(false)
	pollTaskEnd(t, h, "ctx-1", taskID, a2a.TaskStateRejected)
}

// TestNextTask_LostReloadStillRuns confirms a next task whose session could not read it back right after recording it is run by the holder once the log returns.
func TestNextTask_LostReloadStillRuns(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	flaky := &loadFailingEventLog{EventLog: h.sessions.relayer.Log}
	h.sessions.relayer.Log = flaky
	if first, err := sendInContext(t, h, "first"); err != nil || first.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("first task = %+v, %v", first, err)
	}
	row, err := h.sessions.store.GetSession(context.Background(), "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	// Everything before the next task is recorded still reads the log.
	flaky.failWhenTaskChanges(h.sessions.store, row.taskID)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("next"))
	msg.ContextID = "ctx-1"
	if _, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}); err == nil {
		t.Fatal("a send whose session could not read the log succeeded")
	}
	flaky.heal()
	taskID := pollNextTask(t, h, "ctx-1", row.taskID)
	pollTaskEnd(t, h, "ctx-1", taskID, a2a.TaskStateCompleted)
}

// loadFailingEventLog fails session reads once the session's current task is no longer the one it was told to watch.
type loadFailingEventLog struct {
	eventlog.EventLog
	mu    sync.Mutex
	store *sqlSessionStore
	task  string
}

func (l *loadFailingEventLog) failWhenTaskChanges(store *sqlSessionStore, task string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.store, l.task = store, task
}

func (l *loadFailingEventLog) heal() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.store = nil
}

func (l *loadFailingEventLog) EventsBySessionID(ctx context.Context, id string) ([]*proto.StepEvent, error) {
	l.mu.Lock()
	store, task := l.store, l.task
	l.mu.Unlock()
	if store != nil {
		if row, err := store.GetSession(ctx, id); err == nil && row.taskID != task {
			return nil, errors.New("log is down")
		}
	}
	return l.EventLog.EventsBySessionID(ctx, id)
}

// pollNextTask waits until the session's current task is not prior, and returns it.
func pollNextTask(t *testing.T, h *serverRequestHandler, sessionID, prior string) a2a.TaskID {
	t.Helper()
	var taskID a2a.TaskID
	pollUntil(t, func() (bool, string) {
		row, err := h.sessions.store.GetSession(context.Background(), sessionID)
		if err == nil {
			taskID = a2a.TaskID(row.taskID)
		}
		return err == nil && row.taskID != prior, fmt.Sprintf("session %s never recorded a next task", sessionID)
	})
	return taskID
}

// TestReject_CrashBeforeSettlePublishesNothing confirms a crash between recording the store's refusal of a first message and settling the session publishes nothing on resume, since the store refused the task.
func TestReject_CrashBeforeSettlePublishesNothing(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	ctx := context.Background()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("rejected"))
	msg.ContextID = "ctx-1"
	bootstrap := newBootstrap("a", msg)
	bootstrap.TaskID = a2a.NewTaskID()
	if err := h.sessions.store.CreateSession(ctx, "ctx-1", string(bootstrap.TaskID), "a", "", "pod-0", "uid-0", bootstrap); err != nil {
		t.Fatal(err)
	}
	s, _, _, err := loadServerSession(ctx, h.sessions.store, h.sessions.relayer.Log, h.tasks(), "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	// The refusal and the task's end are one transaction, and the crash comes right after it.
	if err := s.ss.store.Admit(ctx, "ctx-1", admissionRefused, bootstrap.TaskID); err != nil {
		t.Fatal(err)
	}
	resumeHeld(t, h.sessions, "ctx-1", h.tasks())
	pollTaskEnd(t, h, "ctx-1", bootstrap.TaskID, a2a.TaskStateRejected)
	if row, err := h.sessions.store.SessionTask(ctx, bootstrap.TaskID); err != nil || !row.ended {
		t.Errorf("task row = %+v, %v, want it ended with nothing to publish", row, err)
	}
	if got := pub.snapshot(); len(got) != 0 {
		t.Errorf("published %v, want nothing for a task the store refused", got)
	}
}

// TestSession_RowIsReadOnly confirms no code but the session store sets a field of a session's row, so a row is what the database held when it was read.
func TestSession_RowIsReadOnly(t *testing.T) {
	forEachFunc(t, func(fset *token.FileSet, file string, fn *ast.FuncDecl) {
		if file == "sessionstore.go" {
			return
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			assign, ok := n.(*ast.AssignStmt)
			if !ok {
				return true
			}
			for _, lhs := range assign.Lhs {
				if sel, ok := lhs.(*ast.SelectorExpr); ok {
					if root, ok := sel.X.(*ast.Ident); ok && root.Name == "row" {
						t.Errorf("%s: %s writes row.%s, which only the session store may", fset.Position(assign.Pos()), fn.Name.Name, sel.Sel.Name)
					}
				}
			}
			return true
		})
	})
}

// TestSession_HolderReadsOnlyStaticColumns confirms the functions a holder runs read only the row's columns that change under its claim alone, so what another replica changes is always read from the database.
func TestSession_HolderReadsOnlyStaticColumns(t *testing.T) {
	// relaySession reads only these static columns, for the relay.
	// Only the holder writes message, under its claim, so its row holds the message it wrote.
	static := map[string]bool{"id": true, "taskID": true, "ownerAgent": true, "ownerHarness": true, "message": true, "followUp": true, "relaySession": true}
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		takesRow, takesTasks := false, false
		for _, field := range fn.Type.Params.List {
			for _, name := range field.Names {
				takesRow = takesRow || name.Name == "row"
				takesTasks = takesTasks || name.Name == "tasks"
			}
		}
		if !takesRow || !takesTasks {
			return
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if root, ok := sel.X.(*ast.Ident); ok && root.Name == "row" && !static[sel.Sel.Name] {
					t.Errorf("%s: %s reads row.%s, which another replica may have changed since the holder read the row", fset.Position(sel.Pos()), fn.Name.Name, sel.Sel.Name)
				}
			}
			return true
		})
	})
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

// TestContinueSession_TaskEndedBeforeClaim confirms a follow-up whose task ended after continueTask checked it is refused under the claim, and not delivered to the ended task.
func TestContinueSession_TaskEndedBeforeClaim(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	first, err := sendInContext(t, h, "first")
	if err != nil || first.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("first task = %+v, %v", first, err)
	}
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("late"))
	msg.ContextID, msg.TaskID = "ctx-1", first.ID
	if _, err := h.sessions.Deliver(context.Background(), "ctx-1", h.agent, "", msg, false, h.tasks()); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Fatalf("a follow-up to an ended task = %v, want ErrUnsupportedOperation", err)
	}
	pollOwnerPod(t, h.sessions.store, "ctx-1", "")
}

// TestRequest_WaitsForResume confirms a message that arrives before this replica resumed its sessions claims nothing until then, so resuming can't take its session.
func TestRequest_WaitsForResume(t *testing.T) {
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	resumed := make(chan struct{})
	h.sessions.resumed = resumed
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("early"))
	msg.ContextID = "ctx-1"
	if _, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a message before the resume finished = %v, want it waiting", err)
	}
	if _, err := h.sessions.store.GetSession(context.Background(), "ctx-1"); err == nil {
		t.Fatal("a message before the resume finished created its session")
	}
	close(resumed)
	if task, err := sendInContext(t, h, "after"); err != nil || task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("a message after the resume finished = %+v, %v", task, err)
	}
}

// actsOnSession reports whether fn takes a session's row, which every helper that reads or writes a session does.
func actsOnSession(fn *ast.FuncDecl) bool {
	for _, field := range fn.Type.Params.List {
		if star, ok := field.Type.(*ast.StarExpr); ok {
			if id, ok := star.X.(*ast.Ident); ok && id.Name == "sessionRow" {
				return true
			}
		}
	}
	return false
}

// TestSessionsManager_EntryPointsRunNoSessionHelper confirms the exported entry points the server calls run no package-level helper that acts on a session, so only manager methods run relay helpers and write sessions and logs.
func TestSessionsManager_EntryPointsRunNoSessionHelper(t *testing.T) {
	helpers := map[string]bool{}
	forEachFunc(t, func(_ *token.FileSet, _ string, fn *ast.FuncDecl) {
		if fn.Recv == nil && actsOnSession(fn) {
			helpers[fn.Name.Name] = true
		}
	})
	// The exported entry points are what the server calls, so they reach relays only through session and manager methods.
	forEachFunc(t, func(fset *token.FileSet, file string, fn *ast.FuncDecl) {
		if file != "sessions.go" || !fn.Name.IsExported() {
			return
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if id, ok := call.Fun.(*ast.Ident); ok && helpers[id.Name] {
					t.Errorf("%s: %s calls %s, which only a session or manager method may", fset.Position(call.Pos()), fn.Name.Name, id.Name)
				}
			}
			return true
		})
	})
}

// errCrashed is what every durable operation of a crashed process returns.
var errCrashed = errors.New("process crashed")

// crashClock counts a process's durable operations and kills the process at one of them.
type crashClock struct {
	mu   sync.Mutex
	at   int
	n    int
	last string
	dead chan struct{}
}

func newCrashClock() *crashClock { return &crashClock{dead: make(chan struct{})} }

// arm makes the at-th durable operation from now, counted from 1, the first that does not happen, and 0 never crashes.
func (c *crashClock) arm(at int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at, c.n = at, 0
}

// die stops the process's durable operations from now on.
func (c *crashClock) die() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dieLocked()
}

func (c *crashClock) dieLocked() {
	select {
	case <-c.dead:
	default:
		close(c.dead)
	}
}

func (c *crashClock) crashed() bool {
	select {
	case <-c.dead:
		return true
	default:
		return false
	}
}

// tick is called before a durable operation, and an error means the process died before the operation.
func (c *crashClock) tick(what string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.crashed() {
		return errCrashed
	}
	c.n++
	if c.at > 0 && c.n >= c.at {
		c.last = what
		c.dieLocked()
		return errCrashed
	}
	return nil
}

// alive is called before a read, which a dead process can't do either.
func (c *crashClock) alive() error {
	if c.crashed() {
		return errCrashed
	}
	return nil
}

// count returns how many durable operations happened since arm.
func (c *crashClock) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// crashConnector opens SQLite connections whose writes go through a crashClock.
type crashConnector struct {
	dsn   string
	clock *crashClock
}

func (c *crashConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := (&sqlite.Driver{}).Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &crashConn{Conn: conn, clock: c.clock}, nil
}

func (c *crashConnector) Driver() driver.Driver { return &sqlite.Driver{} }

type crashConn struct {
	driver.Conn
	clock *crashClock
}

func (c *crashConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(strings.TrimSpace(query), "CREATE") {
		return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	}
	if err := c.clock.tick(strings.Join(strings.Fields(query), " ")); err != nil {
		return nil, err
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *crashConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.clock.alive(); err != nil {
		return nil, err
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *crashConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.clock.alive(); err != nil {
		return nil, err
	}
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &crashTx{Tx: tx, clock: c.clock}, nil
}

type crashTx struct {
	driver.Tx
	clock *crashClock
}

// Commit of a dead process rolls back, as the database does for a connection that went away.
func (t *crashTx) Commit() error {
	if err := t.clock.tick("commit"); err != nil {
		t.Tx.Rollback()
		return err
	}
	return t.Tx.Commit()
}

// crashEventLog is an event log whose appends go through a crashClock.
type crashEventLog struct {
	eventlog.EventLog
	clock *crashClock
}

func (l *crashEventLog) Append(ctx context.Context, ev *proto.StepEvent) (int64, error) {
	if err := l.clock.tick("append to " + ev.ConversationId); err != nil {
		return 0, err
	}
	return l.EventLog.Append(ctx, ev)
}

func (l *crashEventLog) Events(ctx context.Context, id string) ([]*proto.StepEvent, error) {
	if err := l.clock.alive(); err != nil {
		return nil, err
	}
	return l.EventLog.Events(ctx, id)
}

func (l *crashEventLog) EventsBySessionID(ctx context.Context, id string) ([]*proto.StepEvent, error) {
	if err := l.clock.alive(); err != nil {
		return nil, err
	}
	return l.EventLog.EventsBySessionID(ctx, id)
}

func (l *crashEventLog) LastSessionStep(ctx context.Context, id string) (int64, error) {
	if err := l.clock.alive(); err != nil {
		return 0, err
	}
	return l.EventLog.LastSessionStep(ctx, id)
}

// crashRecorder is a task store that outlives the process, whose calls go through the process's crashClock.
type crashRecorder struct {
	recordingRecorder *recordingRecorder
	clock             *crashClock
}

func (r *crashRecorder) RecordCall(context.Context, *a2a.Message) {}

// Task reads the task store, which is no durable operation, so it never crashes the process.
func (r *crashRecorder) Task(ctx context.Context, sessionID, agent string, taskID a2a.TaskID) (*a2a.Task, error) {
	return r.recordingRecorder.Task(ctx, sessionID, agent, taskID)
}

func (r *crashRecorder) Accept(ctx context.Context, sessionID, agent string, input *a2a.Message, taskID, assignedTaskID string) (bool, error) {
	if err := r.clock.tick("accept " + assignedTaskID); err != nil {
		return false, err
	}
	return r.recordingRecorder.Accept(ctx, sessionID, agent, input, taskID, assignedTaskID)
}

func (r *crashRecorder) Withdraw(ctx context.Context, sessionID, agent string, input *a2a.Message, assignedTaskID string) error {
	if err := r.clock.tick("withdraw " + assignedTaskID); err != nil {
		return err
	}
	return r.recordingRecorder.Withdraw(ctx, sessionID, agent, input, assignedTaskID)
}

func (r *crashRecorder) Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error {
	if err := r.clock.tick(fmt.Sprintf("publish %s %s", update.TaskID, update.Status.State)); err != nil {
		return err
	}
	return r.recordingRecorder.Publish(ctx, sessionID, agent, input, update, artifacts)
}

// crashAgent is an actor whose memory survives every crash, so a redone turn answers exactly as before, as a checkpointed agent does.
type crashAgent struct {
	mu   sync.Mutex
	done map[string]*hop.Envelope
	*relaytest.FakeDeleterHarness
}

// newCrashAgent returns an agent that answers each turn with respond once.
func newCrashAgent(respond func(in *hop.Envelope) *hop.Envelope) *crashAgent {
	a := &crashAgent{done: map[string]*hop.Envelope{}}
	a.FakeDeleterHarness = &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		a.mu.Lock()
		defer a.mu.Unlock()
		out, ok := a.done[in.StepID]
		if !ok {
			out = respond(in)
			a.done[in.StepID] = out
		}
		return out, nil
	}}}
	return a
}

// crashContext is the context every crash scenario's client uses.
const crashContext = "ctx-1"

// crashWorld is what outlives every process of one run: the database file, the task store and the agents.
type crashWorld struct {
	path   string
	tasks  *recordingRecorder
	agents map[string]*crashAgent
	// probe reads and writes the database without going through any process's crashClock.
	probe *sqlSessionStore
	// el reads the event log without going through any process's crashClock.
	el eventlog.EventLog
}

func newCrashWorld(t *testing.T) *crashWorld {
	t.Helper()
	path := filepath.Join(t.TempDir(), "crash.db")
	el, err := eventlog.OpenSQLiteEventLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { el.Close() })
	db, dialect, _ := eventlog.SQLDB(el)
	probe, err := newSQLSessionStore(context.Background(), db, dialect)
	if err != nil {
		t.Fatal(err)
	}
	return &crashWorld{path: path, tasks: &recordingRecorder{}, agents: map[string]*crashAgent{}, probe: probe, el: el}
}

// crashProcess is one checkpointd process on a crashWorld.
type crashProcess struct {
	clock  *crashClock
	h      *serverRequestHandler
	cancel context.CancelFunc
	ctx    context.Context
	close  func()
	// resumed is closed once the process resumed the sessions it owns.
	resumed chan struct{}
}

// allDeadChecker reports every pod but the asking one as gone.
type allDeadChecker struct{ this string }

func (c allDeadChecker) PodExists(_ context.Context, _, pod, _ string) (bool, error) {
	return pod == c.this, nil
}

// boot starts a process as server.go does, which crashes at its at-th durable operation unless at is 0.
// A process named like the last one resumes its own sessions, and any other salvages the dead one's.
func (w *crashWorld) boot(t *testing.T, at int, pod string, salvage bool) *crashProcess {
	t.Helper()
	clock := newCrashClock()
	el, err := eventlog.OpenSQLiteEventLog(w.path)
	if err != nil {
		t.Fatal(err)
	}
	logged := &crashEventLog{EventLog: el, clock: clock}
	db := sql.OpenDB(&crashConnector{dsn: fmt.Sprintf("%s?_pragma=busy_timeout(10000)&_txlock=immediate", w.path), clock: clock})
	store, err := newSQLSessionStore(context.Background(), db, "sqlite")
	if err != nil {
		t.Fatal(err)
	}
	reg := controller.NewRegistry()
	for id, a := range w.agents {
		if err := reg.RegisterHarness(id, harness.Harness(a.FakeDeleterHarness)); err != nil {
			t.Fatal(err)
		}
	}
	c, err := controller.New(context.Background(), controller.Config{Registry: reg, EventLogBuilder: func() (eventlog.EventLog, error) { return logged, nil }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &crashProcess{clock: clock, cancel: cancel, ctx: ctx, resumed: make(chan struct{})}
	recorder := &crashRecorder{recordingRecorder: w.tasks, clock: clock}
	ss := testSessions(c, logged, store, pod, pod)
	ss.resumed = p.resumed
	p.h = &serverRequestHandler{agent: "a", sessions: ss, recorder: recorder}
	clock.arm(at)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if salvage {
			for {
				if _, err := ss.Salvage(ctx, recorder, allDeadChecker{pod}, "ns"); err == nil || ctx.Err() != nil {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
		} else {
			for ss.Resume(ctx, recorder) != nil && ctx.Err() == nil {
				time.Sleep(10 * time.Millisecond)
			}
		}
		close(p.resumed)
		for ctx.Err() == nil {
			if salvage {
				ss.Salvage(ctx, recorder, allDeadChecker{pod}, "ns")
			}
			ss.ServeCancellations(ctx, recorder)
			ss.ServeTerminations(ctx, recorder)
			ss.SyncTaskStore(ctx, recorder)
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	p.close = func() {
		wg.Wait()
		db.Close()
		el.Close()
	}
	return p
}

// kill stops everything the process still runs, none of which can reach durable state anymore.
func (p *crashProcess) kill(t *testing.T) {
	t.Helper()
	p.clock.die()
	p.cancel()
	p.h.sessions.StartDrain()
	// A goroutine still in a call to the dead database gives its entry back once that call fails.
	deadline := time.Now().Add(2 * time.Second)
	for ss := p.h.sessions; ss.Active() > 0 && time.Now().Before(deadline); {
		ss.mu.Lock()
		var ids []string
		for id := range ss.active {
			ids = append(ids, id)
		}
		ss.mu.Unlock()
		for _, id := range ids {
			ss.cancelRunning(id)
		}
		time.Sleep(time.Millisecond)
	}
	p.close()
}

// crashClient is a client that retries until it reached its goal, and sees only the results of its calls and what GetTask answers.
type crashClient struct {
	world *crashWorld
	h     *serverRequestHandler
	// ended holds the first end the client read of each task, which must never change.
	ended map[a2a.TaskID]a2a.TaskState
	// first is the task of the context's first message.
	first a2a.TaskID
	// answered reports that the client sent its one answer, which it never sends again.
	answered bool
	// tried holds each one-time request the client sent, whose answer a crash may have kept from it.
	tried map[string]bool
	// violations are the broken guarantees the client noticed.
	violations []string
}

func (c *crashClient) message(taskID a2a.TaskID, text string) *a2a.SendMessageRequest {
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))
	msg.ContextID, msg.TaskID = crashContext, taskID
	return &a2a.SendMessageRequest{Message: msg}
}

// current returns the session's current task and state, once the session exists.
func (c *crashClient) current(ctx context.Context) (a2a.TaskID, a2a.TaskState, bool) {
	row, err := c.world.probe.GetSession(ctx, crashContext)
	if err != nil {
		return "", "", false
	}
	task, err := storedTask(ctx, c.h, a2a.TaskID(row.taskID))
	if err != nil {
		return "", "", false
	}
	c.observe(task.ID, task.Status.State)
	return task.ID, task.Status.State, true
}

// observe remembers what the client read of a task's end, and reports an end that changed.
func (c *crashClient) observe(id a2a.TaskID, state a2a.TaskState) {
	if prior, ok := c.ended[id]; ok && prior != state {
		c.violations = append(c.violations, fmt.Sprintf("task %s read %s after it read as ended %s", id, state, prior))
	}
	if state.Terminal() {
		c.ended[id] = state
	}
}

// start sends text as the context's first message unless the session already exists.
func (c *crashClient) start(ctx context.Context, text string) {
	if _, err := c.world.probe.GetSession(ctx, crashContext); errors.Is(err, sql.ErrNoRows) {
		c.h.SendMessage(ctx, c.message("", text))
	}
}

// waitFor polls until the current task reads one of states, and returns false only when ctx ended.
func (c *crashClient) waitFor(ctx context.Context, states ...a2a.TaskState) (a2a.TaskID, a2a.TaskState, bool) {
	for ctx.Err() == nil {
		if id, state, ok := c.current(ctx); ok {
			for _, want := range states {
				if state == want {
					return id, state, true
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return "", "", false
}

// released polls until nobody owns the session, and returns false only when ctx ended.
func (c *crashClient) released(ctx context.Context) bool {
	for ctx.Err() == nil {
		if row, err := c.world.probe.GetSession(ctx, crashContext); err == nil && row.ownerPod == "" {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// crashScenario is one thing a client does, with what must hold however often processes crash during it.
type crashScenario struct {
	name  string
	setup func(w *crashWorld)
	// drive runs the client until it reached its goal, from wherever a crash left it, and returns false only when ctx ended.
	drive func(ctx context.Context, c *crashClient) bool
	// check inspects the world once the client reached its goal and every session settled.
	check func(t *testing.T, w *crashWorld, c *crashClient)
}

// answering is agent "a" of w, which waits on "wait", calls b on "call", answers a plain message on "plain", and completes anything else.
func (w *crashWorld) answering(in *hop.Envelope) *hop.Envelope {
	if in.Cancel {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCanceled, "")
	}
	if in.From == "b" {
		// An agent's task is the one its first message named, whichever message it answers.
		row, err := w.probe.GetSession(context.Background(), crashContext)
		if err != nil {
			panic(err)
		}
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "b:"+relaytest.TextOf(relaytest.InMessage(in)))
		reply.Data.Task.ID = a2a.TaskID(row.taskID)
		return reply
	}
	switch text := relaytest.TextOf(relaytest.InMessage(in)); text {
	case "wait":
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting")
	case "call":
		call := &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, TaskID: in.TaskID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work")), Type: hop.DataTypeMessage}}
		return call
	case "plain":
		return relaytest.ReplyFrom(in, "a", "", "just text")
	default:
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "echo:"+text)
	}
}

// answeringB is agent "b", which answers every call.
func answeringB(in *hop.Envelope) *hop.Envelope {
	reply := relaytest.ReplyFrom(in, "b", "a", "ok")
	reply.Correlation = in.Correlation
	return reply
}

func standardAgents(w *crashWorld) {
	w.agents["a"], w.agents["b"] = newCrashAgent(w.answering), newCrashAgent(answeringB)
}

// crashScenarios covers every path a session's state changes on.
var crashScenarios = []crashScenario{
	{
		// b's actor is lost for good, so every turn delivered to it fails the same way, which a crash at any point meets again.
		name: "lost-actor",
		setup: func(w *crashWorld) {
			w.agents["a"] = newCrashAgent(w.answering)
			w.agents["b"] = &crashAgent{done: map[string]*hop.Envelope{}, FakeDeleterHarness: &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				return nil, fmt.Errorf("resuming b's actor: %w", harness.ErrActorLost)
			}}}}
		},
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "call")
			if _, _, ok := c.waitFor(ctx, a2a.TaskStateFailed); !ok {
				return false
			}
			// A TERMINATED session is never resumed, so its end is the goal, whether or not a crash left it owned.
			for ctx.Err() == nil {
				if row, err := c.world.probe.GetSession(ctx, crashContext); err == nil && row.state == sessionStateTerminated {
					return true
				}
				time.Sleep(5 * time.Millisecond)
			}
			return false
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			row, err := w.probe.GetSession(context.Background(), crashContext)
			if err != nil || row.state != sessionStateTerminated {
				t.Errorf("session = %+v, %v, want it TERMINATED once its actor was lost", row, err)
			}
			wantDeleted(t, w)
		},
	},
	{
		name:  "call-chain",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "call")
			_, _, ok := c.waitFor(ctx, a2a.TaskStateCompleted)
			return ok
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantInputs(t, w, "work", 1)
			wantActors(t, w)
		},
	},
	{
		name:  "follow-up",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			for ctx.Err() == nil {
				id, state, ok := c.waitFor(ctx, a2a.TaskStateInputRequired, a2a.TaskStateCompleted)
				if !ok {
					return false
				}
				if state == a2a.TaskStateCompleted {
					return true
				}
				c.h.SendMessage(ctx, c.message(id, "answer"))
				time.Sleep(5 * time.Millisecond)
			}
			return false
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) { wantInputs(t, w, "answer", 1) },
	},
	{
		// The client answers once and never resends, so only the record can carry an answer a crash interrupted.
		name:  "follow-up-once",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			id, state, ok := c.waitFor(ctx, a2a.TaskStateInputRequired, a2a.TaskStateCompleted)
			if !ok {
				return false
			}
			if state == a2a.TaskStateInputRequired && !c.answered {
				c.answered = true
				c.h.SendMessage(ctx, c.message(id, "answer"))
			}
			return c.released(ctx)
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {},
	},
	{
		name:  "next-task",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "one")
			for ctx.Err() == nil {
				id, _, ok := c.waitFor(ctx, a2a.TaskStateCompleted)
				if !ok {
					return false
				}
				if c.first == "" {
					c.first = id
				}
				if id != c.first {
					return true
				}
				c.h.SendMessage(ctx, c.message("", "two"))
				time.Sleep(5 * time.Millisecond)
			}
			return false
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantInputs(t, w, "one", 1)
			wantInputs(t, w, "two", 1)
		},
	},
	{
		name:  "message-reply",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "plain")
			return c.released(ctx)
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			row, err := w.probe.GetSession(context.Background(), crashContext)
			if err != nil {
				t.Fatal(err)
			}
			if got := lastPublished(w, a2a.TaskID(row.taskID)); got != a2a.TaskStateFailed {
				t.Errorf("the task store holds %q for a task answered with a message, want it withdrawn", got)
			}
		},
	},
	{
		name:  "cancel-waiting",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			id, _, ok := c.waitFor(ctx, a2a.TaskStateInputRequired, a2a.TaskStateCanceled)
			if !ok {
				return false
			}
			for ctx.Err() == nil {
				if task, err := c.h.CancelTask(ctx, &a2a.CancelTaskRequest{ID: id}); err == nil {
					c.observe(task.ID, task.Status.State)
					return task.Status.State == a2a.TaskStateCanceled
				}
				time.Sleep(5 * time.Millisecond)
			}
			return false
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCanceled)
			wantCancelHops(t, w, 1)
		},
	},
	{
		name: "cancel-compensation",
		setup: func(w *crashWorld) {
			w.agents["a"] = newCrashAgent(w.answering)
			// b's running turn is when the cancellation arrives, so it replaces b's reply.
			w.agents["b"] = newCrashAgent(func(in *hop.Envelope) *hop.Envelope {
				row, err := w.probe.GetSession(context.Background(), crashContext)
				if err == nil {
					w.probe.RequestCancel(context.Background(), a2a.TaskID(row.taskID), crashContext)
				}
				return answeringB(in)
			})
		},
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "call")
			_, _, ok := c.waitFor(ctx, a2a.TaskStateCanceled)
			return ok
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCanceled)
			wantCancelHops(t, w, 1)
			wantCanceledAnswers(t, w, 1)
		},
	},
	{
		name:  "end-context",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "call")
			if _, _, ok := c.waitFor(ctx, a2a.TaskStateCompleted); !ok {
				return false
			}
			return c.terminate(ctx, func() { c.h.EndContext(ctx, crashContext, "a") })
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCompleted)
			wantDeleted(t, w)
		},
	},
	{
		name:  "end-context-waiting",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			if _, _, ok := c.waitFor(ctx, a2a.TaskStateInputRequired, a2a.TaskStateCanceled); !ok {
				return false
			}
			return c.terminate(ctx, func() { c.h.EndContext(ctx, crashContext, "a") })
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCanceled)
			wantDeleted(t, w)
		},
	},
	{
		name:  "idle-retention",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "done")
			if _, _, ok := c.waitFor(ctx, a2a.TaskStateCompleted); !ok {
				return false
			}
			// server.go starts its retention only once it resumed, and waitResumed is what EndContext and messages do instead.
			if c.h.sessions.waitResumed(ctx) != nil {
				return false
			}
			return c.terminate(ctx, func() { c.h.endIdleSession(ctx, crashContext, time.Now().Add(time.Hour)) })
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCompleted)
			wantDeleted(t, w)
		},
	},
	// The scenarios below send a request once and then another one, so a crash during the first leaves the second to arrive while its holder is dead or recovering.
	{
		name:  "then-cancel-follow-up",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			if !c.tried["follow-up"] {
				id, _, ok := c.waitFor(ctx, a2a.TaskStateInputRequired)
				if !ok {
					return false
				}
				c.once("follow-up", func() { c.h.SendMessage(ctx, c.message(id, "wait")) })
			}
			return c.cancel(ctx)
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCanceled)
			wantStoreEnded(t, w)
			// The agent waited for the follow-up, so it gets its cancellation turn even when the follow-up was never delivered.
			wantCancelHops(t, w, 1)
		},
	},
	{
		name:  "then-cancel-first-message",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			if !c.started(ctx, "wait") {
				return false
			}
			return c.cancel(ctx)
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantEnd(t, w, a2a.TaskStateCanceled)
			wantStoreEnded(t, w)
		},
	},
	{
		name:  "then-end-first-message",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			if !c.started(ctx, "wait") {
				return false
			}
			return c.terminate(ctx, func() { c.h.EndContext(ctx, crashContext, "a") })
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantStoreEnded(t, w)
			wantDeleted(t, w)
		},
	},
	{
		name:  "then-end-follow-up",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			if !c.tried["follow-up"] {
				id, _, ok := c.waitFor(ctx, a2a.TaskStateInputRequired)
				if !ok {
					return false
				}
				c.once("follow-up", func() { c.h.SendMessage(ctx, c.message(id, "wait")) })
			}
			return c.terminate(ctx, func() { c.h.EndContext(ctx, crashContext, "a") })
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			wantStoreEnded(t, w)
			wantDeleted(t, w)
		},
	},
	{
		name:  "then-message-cancel",
		setup: standardAgents,
		drive: func(ctx context.Context, c *crashClient) bool {
			c.start(ctx, "wait")
			if !c.tried["cancel"] {
				id, _, ok := c.waitFor(ctx, a2a.TaskStateInputRequired)
				if !ok {
					return false
				}
				c.first = id
				c.once("cancel", func() { c.h.CancelTask(ctx, &a2a.CancelTaskRequest{ID: id}) })
			}
			for ctx.Err() == nil {
				// A cancellation a crash lost before it was durable is asked for again, since the next task waits for the first to end.
				if state, err := derivedState(ctx, c.world.probe, c.world.el, c.first, "a"); err == nil && !state.Terminal() {
					c.h.CancelTask(ctx, &a2a.CancelTaskRequest{ID: c.first})
					continue
				}
				if result, err := c.h.SendMessage(ctx, c.message("", "next")); err == nil {
					if task, ok := result.(*a2a.Task); ok && task.ID != c.first && task.Status.State == a2a.TaskStateCompleted {
						return true
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
			return false
		},
		check: func(t *testing.T, w *crashWorld, c *crashClient) {
			if state, err := derivedState(context.Background(), w.probe, w.el, c.first, "a"); err != nil || state != a2a.TaskStateCanceled {
				t.Errorf("the first task reads %s, %v, want canceled", state, err)
			}
			wantEnd(t, w, a2a.TaskStateCompleted)
			wantStoreEnded(t, w)
		},
	},
}

// once sends request name once, marking it sent first, since a crash may keep its answer from the client.
func (c *crashClient) once(name string, send func()) {
	if c.tried == nil {
		c.tried = map[string]bool{}
	}
	c.tried[name] = true
	send()
}

// started sends text as the context's first message once, and then until the session exists, since a crash before the session's row leaves nothing to act on, and returns false only when ctx ended.
func (c *crashClient) started(ctx context.Context, text string) bool {
	if !c.tried["first"] {
		c.once("first", func() { c.start(ctx, text) })
	}
	for ctx.Err() == nil {
		if _, err := c.world.probe.GetSession(ctx, crashContext); err == nil {
			return true
		}
		c.start(ctx, text)
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// cancel cancels the session's current task until CancelTask answers, and reports whether the task ended canceled, or false when ctx ended.
func (c *crashClient) cancel(ctx context.Context) bool {
	for ctx.Err() == nil {
		row, err := c.world.probe.GetSession(ctx, crashContext)
		if err == nil {
			if task, err := c.h.CancelTask(ctx, &a2a.CancelTaskRequest{ID: a2a.TaskID(row.taskID)}); err == nil {
				c.observe(task.ID, task.Status.State)
				return task.Status.State == a2a.TaskStateCanceled
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// terminate repeats end until the session terminated, and returns false only when ctx ended.
func (c *crashClient) terminate(ctx context.Context, end func()) bool {
	for ctx.Err() == nil {
		if row, err := c.world.probe.GetSession(ctx, crashContext); err == nil && row.state == sessionStateTerminated {
			return true
		}
		end()
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// sessionInputs returns every logged input of the session, parsed.
func sessionInputs(t *testing.T, w *crashWorld) []*hop.Envelope {
	t.Helper()
	events, err := w.el.EventsBySessionID(context.Background(), crashContext)
	if err != nil {
		t.Fatal(err)
	}
	var inputs []*hop.Envelope
	for _, ev := range events {
		if !relay.IsInput(ev) || relay.IsRecord(ev) {
			continue
		}
		if env, ok := hop.Parse(relay.NewestText(ev.Steps)); ok {
			inputs = append(inputs, env)
		}
	}
	return inputs
}

func wantInputs(t *testing.T, w *crashWorld, text string, want int) {
	t.Helper()
	got := 0
	for _, env := range sessionInputs(t, w) {
		if relaytest.TextOf(relaytest.InMessage(env)) == text {
			got++
		}
	}
	if got != want {
		t.Errorf("input %q logged %d times, want %d", text, got, want)
	}
}

func wantCancelHops(t *testing.T, w *crashWorld, want int) {
	t.Helper()
	got := 0
	for _, env := range sessionInputs(t, w) {
		if env.Cancel {
			got++
		}
	}
	if got != want {
		t.Errorf("the cancel handler's turn logged %d times, want %d", got, want)
	}
}

func wantCanceledAnswers(t *testing.T, w *crashWorld, want int) {
	t.Helper()
	got := 0
	for _, env := range sessionInputs(t, w) {
		if env.Data.Task != nil && env.Data.Task.Status.State == a2a.TaskStateCanceled {
			got++
		}
	}
	if got != want {
		t.Errorf("the canceled answer logged %d times, want %d", got, want)
	}
}

func wantActors(t *testing.T, w *crashWorld) {
	t.Helper()
	for _, agent := range []string{"a", "b"} {
		events, err := w.el.Events(context.Background(), relay.ActorID(crashContext, agent))
		if err != nil || len(events) == 0 {
			t.Errorf("actor of %s logged nothing: %v", agent, err)
		}
	}
}

func wantDeleted(t *testing.T, w *crashWorld) {
	t.Helper()
	a := w.agents["a"]
	if len(a.DeletedActors()) == 0 {
		t.Error("a terminated session's first actor was never deleted")
	}
}

// wantStoreEnded confirms every task the task store holds has ended, since the store must never be left holding a task nothing runs.
func wantStoreEnded(t *testing.T, w *crashWorld) {
	t.Helper()
	w.tasks.mu.Lock()
	defer w.tasks.mu.Unlock()
	for id, task := range w.tasks.held {
		if !task.Status.State.Terminal() {
			t.Errorf("the task store holds task %s as %s, which nothing runs anymore", id, task.Status.State)
		}
	}
}

func lastPublished(w *crashWorld, id a2a.TaskID) a2a.TaskState {
	var last a2a.TaskState
	for _, p := range w.tasks.snapshot() {
		if p.id == id {
			last = p.state
		}
	}
	return last
}

func wantEnd(t *testing.T, w *crashWorld, want a2a.TaskState) {
	t.Helper()
	row, err := w.probe.GetSession(context.Background(), crashContext)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := derivedState(context.Background(), w.probe, w.el, a2a.TaskID(row.taskID), "a")
	if err != nil {
		t.Fatal(err)
	}
	if stored != want {
		t.Errorf("the task reads %s, want %s", stored, want)
	}
	if got := lastPublished(w, a2a.TaskID(row.taskID)); got != want {
		t.Errorf("the task store holds %q, want %s", got, want)
	}
}

// checkDurability checks what must hold for every session after any crash, whatever its client did.
// scannedState returns task id's state as one plain scan of the session's log finds it, independently of the relay's derivation.
// It is checkpointd's end when the tables or a TaskEnded record hold one, and the first agent's latest report under the task's ID otherwise.
// It reports false when neither exists, or while a compensation runs, whose reports aren't the task's.
func scannedState(t *testing.T, w *crashWorld, id a2a.TaskID) (a2a.TaskState, bool) {
	t.Helper()
	ctx := context.Background()
	row, err := w.probe.SessionTask(ctx, id)
	if err != nil {
		return "", false
	}
	if row.rejected {
		return a2a.TaskStateRejected, true
	}
	events, err := w.el.EventsBySessionID(ctx, crashContext)
	if err != nil {
		t.Fatal(err)
	}
	var report a2a.TaskState
	compensating := false
	for _, ev := range events {
		var r relay.Record
		if relay.IsRecord(ev) && json.Unmarshal([]byte(relay.NewestText(ev.Steps)), &r) == nil {
			switch id {
			case r.TaskEnded:
				return r.State, true
			case r.Compensating:
				compensating = true
			}
			continue
		}
		env, ok := hop.Parse(relay.NewestText(ev.Steps))
		if !ok || relay.IsInput(ev) || env.From != "a" || env.Data.Task == nil || env.Data.Task.ID != id || !(relay.IsTerminalReply(env) || env.To == env.From) {
			continue
		}
		report = env.Data.Task.Status.State
	}
	switch {
	case row.ended && row.endState != "" && !report.Terminal():
		// A session's end cancels its unfinished task in the tables alone.
		return row.endState, true
	case compensating || report == "":
		return "", false
	}
	return report, true
}

func checkDurability(t *testing.T, w *crashWorld, c *crashClient) {
	t.Helper()
	ctx := context.Background()
	for _, v := range c.violations {
		t.Error(v)
	}
	row, err := w.probe.GetSession(ctx, crashContext)
	if errors.Is(err, sql.ErrNoRows) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if row.ownerPod != "" && row.state != sessionStateTerminated {
		t.Errorf("the settled session is still owned by %q", row.ownerPod)
	}
	if row.state == sessionStateRunning {
		_, step, err := relay.Relayer{Log: w.el}.TaskStatus(ctx, relay.Session{ID: crashContext}, "")
		if err != nil {
			t.Fatal(err)
		}
		if step > row.publishedStep {
			t.Errorf("the released session's task store is behind: step %d, published %d", step, row.publishedStep)
		}
	}
	// Every end the client read still stands, and the task store never changed one.
	for id, state := range c.ended {
		stored, err := derivedState(ctx, w.probe, w.el, id, "a")
		if err != nil {
			t.Errorf("task %s ended %s, and now: %v", id, state, err)
			continue
		}
		if stored != state {
			t.Errorf("task %s ended %s, and now reads %s", id, state, stored)
		}
	}
	// The task store ends up holding what the log says, whenever a crash came between the two.
	last := map[a2a.TaskID]a2a.TaskState{}
	for _, p := range w.tasks.snapshot() {
		last[p.id] = p.state
	}
	reader := testSessions(nil, w.el, w.probe, "", "")
	for id, held := range last {
		status, _, err := logStatus(reader, ctx, id, "a")
		stored, known := status.State(), status.Phase == relay.PhaseTask
		if err != nil || !known {
			continue
		}
		switch state := stored; state {
		case a2a.TaskStateCompleted, a2a.TaskStateInputRequired, a2a.TaskStateFailed:
			if held != state {
				t.Errorf("the task store holds task %s as %s, and the log says %s", id, held, state)
			}
		}
	}
	// The waiting or final status the task store holds is the first agent's last report, read straight from the log, or checkpointd's own end.
	if row.state == sessionStateRunning || row.state == sessionStateTerminated {
		for id, held := range last {
			want, known := scannedState(t, w, id)
			if known && relay.Stopping(want) && held != want {
				t.Errorf("the task store holds task %s as %s, and its agent last reported, or checkpointd ended it, %s", id, held, want)
			}
		}
	}
	ended := map[a2a.TaskID]a2a.TaskState{}
	for _, p := range w.tasks.snapshot() {
		if prior, ok := ended[p.id]; ok && prior != p.state {
			t.Errorf("the task store took %s for task %s after it took the end %s", p.state, p.id, prior)
		}
		if p.state.Terminal() {
			ended[p.id] = p.state
		}
	}
	// Every actor's log alternates inputs and commits, so no turn was lost or overwritten.
	for _, agent := range []string{"a", "b"} {
		events, err := w.el.Events(ctx, relay.ActorID(crashContext, agent))
		if err != nil {
			t.Fatal(err)
		}
		open, seen := false, map[string]bool{}
		for _, ev := range events {
			if relay.IsRecord(ev) {
				continue
			}
			if relay.IsInput(ev) {
				if open {
					t.Errorf("actor %s took an input over a turn it never committed", agent)
				}
				open = true
				if env, ok := hop.Parse(relay.NewestText(ev.Steps)); ok {
					if seen[env.StepID] {
						t.Errorf("actor %s took step %s twice", agent, env.StepID)
					}
					seen[env.StepID] = true
				}
			}
			if ev.State == proto.State_STATE_COMPLETED {
				open = false
			}
		}
		// Ending a session abandons a turn it never committed, since its actors are deleted.
		if open && row.state != sessionStateTerminated {
			t.Errorf("actor %s of the settled session has a turn it never committed", agent)
		}
	}
}

// runCrashes runs sc through one process per entry of crashes, each crashing at that durable operation, and a last one that never crashes.
// It returns how many durable operations the first process did.
func runCrashes(t *testing.T, sc crashScenario, crashes []int, salvage bool) int {
	t.Helper()
	w := newCrashWorld(t)
	sc.setup(w)
	client := &crashClient{world: w, ended: map[a2a.TaskID]a2a.TaskState{}}
	operations := 0
	for i := 0; ; i++ {
		at := 0
		if i < len(crashes) {
			at = crashes[i]
		}
		pod := "local"
		if salvage {
			pod = "pod-" + strconv.Itoa(i)
		}
		p := w.boot(t, at, pod, salvage && i > 0)
		client.h = p.h
		clientCtx, stopClient := context.WithTimeout(p.ctx, 20*time.Second)
		goal := make(chan bool, 1)
		go func() {
			// A client call may be what finds the process dead, which stops its goroutine.
			reached := false
			defer func() { goal <- reached }()
			reached = sc.drive(clientCtx, client)
		}()
		reached, settled := false, false
		select {
		case reached = <-goal:
		case <-p.clock.dead:
			stopClient()
			<-goal
		}
		for reached && !settled && !p.clock.crashed() && clientCtx.Err() == nil {
			// A process that just booted may not have resumed the session it owns yet.
			row, err := w.probe.GetSession(context.Background(), crashContext)
			settled = p.h.sessions.Active() == 0 && (errors.Is(err, sql.ErrNoRows) || (err == nil && (row.ownerPod == "" || row.state == sessionStateTerminated)))
			if !settled {
				time.Sleep(5 * time.Millisecond)
			}
		}
		timedOut := clientCtx.Err() != nil && !p.clock.crashed()
		last, crashed := p.clock.last, p.clock.crashed()
		if i == 0 {
			operations = p.clock.count()
		}
		stopClient()
		p.kill(t)
		if timedOut {
			row, _ := w.probe.GetSession(context.Background(), crashContext)
			events, _ := w.el.EventsBySessionID(context.Background(), crashContext)
			t.Fatalf("stuck after crashes %v: client reached its goal: %v, session %+v, %d events", crashes, reached, row, len(events))
		}
		if crashed && i < len(crashes) {
			t.Logf("process %d crashed before: %s", i, last)
			continue
		}
		if settled {
			break
		}
		t.Fatalf("process %d neither crashed nor settled", i)
	}
	checkDurability(t, w, client)
	sc.check(t, w, client)
	return operations
}

// TestCrashAtEveryDurableOperation crashes each scenario's process before each of its durable operations, restarts it, and checks that no guarantee broke.
// Everything a crashed process did is what the database, the task store and the agents hold, so what it held in memory can't matter unless a guarantee breaks here.
func TestCrashAtEveryDurableOperation(t *testing.T) {
	for _, salvage := range []bool{false, true} {
		mode := "restart"
		if salvage {
			mode = "salvage"
		}
		t.Run(mode, func(t *testing.T) {
			for _, sc := range crashScenarios {
				t.Run(sc.name, func(t *testing.T) {
					t.Parallel()
					operations := runCrashes(t, sc, nil, salvage)
					t.Logf("%d durable operations without a crash", operations)
					for at := 1; at <= operations+2; at++ {
						t.Run(fmt.Sprintf("at=%d", at), func(t *testing.T) {
							t.Parallel()
							runCrashes(t, sc, []int{at}, salvage)
						})
					}
				})
			}
		})
	}
}

// TestCrashDuringRecovery crashes a process and then the processes recovering from it, which CHECKPOINTD_CRASH_DEPTH makes exhaustive up to its value per recovery.
func TestCrashDuringRecovery(t *testing.T) {
	depth, _ := strconv.Atoi(os.Getenv("CHECKPOINTD_CRASH_DEPTH"))
	seconds := []int{1, 2, 3, 5, 8}
	for i := 1; i <= depth; i++ {
		seconds = append(seconds, 8+i)
	}
	for _, sc := range crashScenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			operations := runCrashes(t, sc, nil, false)
			for at := 1; at <= operations; at++ {
				for _, second := range seconds {
					t.Run(fmt.Sprintf("at=%d,then=%d", at, second), func(t *testing.T) {
						t.Parallel()
						runCrashes(t, sc, []int{at, second}, false)
					})
				}
			}
		})
	}
}

// newTestServerController builds a Controller, EventLog, and sqlSessionStore on a temp-file SQLite database, and callers close c.
func newTestServerController(t *testing.T, harnesses map[string]harness.Harness) (*controller.Controller, eventlog.EventLog, *sqlSessionStore) {
	t.Helper()
	el, err := eventlog.OpenSQLiteEventLog(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteEventLog: %v", err)
	}
	db, dialect, ok := eventlog.SQLDB(el)
	if !ok {
		t.Fatalf("eventlog.SQLDB: not a SQL-backed EventLog")
	}
	store, err := newSQLSessionStore(context.Background(), db, dialect)
	if err != nil {
		t.Fatalf("newSQLSessionStore: %v", err)
	}
	reg := controller.NewRegistry()
	for id, h := range harnesses {
		if err := reg.RegisterHarness(id, h); err != nil {
			t.Fatalf("RegisterHarness(%q): %v", id, err)
		}
	}
	c, err := controller.New(context.Background(), controller.Config{
		Registry:        reg,
		EventLogBuilder: func() (eventlog.EventLog, error) { return el, nil },
	})
	if err != nil {
		t.Fatalf("controller.New: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c, el, store
}

// TestNewServerSession_ShortSessionID confirms s.id stays short
// enough for a real session id.
func TestNewServerSession_ShortSessionID(t *testing.T) {
	_, el, store := newTestServerController(t, nil)
	ctx := context.Background()
	msg := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed")
	msg.Data.Message.ContextID = "ctx-1"

	s, err := newServerSession(ctx, store, el, "a", "pod-1", "uid-1", msg)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}
	if status, _, err := logStatus(s.ss, ctx, a2a.TaskID(s.taskID), "a"); err != nil || status.Phase != relay.PhaseUnsent {
		t.Errorf("task phase = %v, %v, want unsent, since nothing was delivered yet", status.Phase, err)
	}
	longestKnownAgent := "crash-test-selfpanic"
	actorID := relay.ActorID(s.id, longestKnownAgent)
	// maxActorIDBytes is Kubernetes' resource name length limit.
	const maxActorIDBytes = 63
	if len(actorID) > maxActorIDBytes {
		t.Errorf("actor id %q for agent %q is %d bytes, over the %d-byte limit", actorID, longestKnownAgent, len(actorID), maxActorIDBytes)
	}
}

func TestLoadServerSession_NotFound(t *testing.T) {
	_, el, store := newTestServerController(t, nil)
	_, _, ok, err := loadServerSession(context.Background(), store, el, &recordingRecorder{}, "never-created")
	if err != nil {
		t.Fatalf("loadServerSession: %v", err)
	}
	if ok {
		t.Error("loadServerSession for an id never created: ok = true, want false")
	}
}

// TestLoadServerSession_RecoversBootstrapBeforeFirstHop confirms a session
// crashed before its first hop was ever recorded still has its bootstrap
// message recoverable, since CreateSession writes both in one INSERT.
func TestLoadServerSession_RecoversBootstrapBeforeFirstHop(t *testing.T) {
	_, el, store := newTestServerController(t, nil)
	ctx := context.Background()
	msg := relaytest.EnvNew(a2a.MessageRoleUser, "checkpointd", "a", "seed-data")
	msg.Data.Message.ContextID = "ctx-1"

	created, err := newServerSession(ctx, store, el, "a", "pod-1", "uid-1", msg)
	if err != nil {
		t.Fatalf("newServerSession: %v", err)
	}

	s, bootstrap, ok, err := loadServerSession(ctx, store, el, &recordingRecorder{}, created.id)
	if err != nil {
		t.Fatalf("loadServerSession: %v", err)
	}
	if !ok {
		t.Fatal("loadServerSession: ok = false, want true")
	}
	if events, err := el.EventsBySessionID(ctx, s.id); err != nil || len(events) != 0 {
		t.Errorf("events = %v, %v, want none, since nothing was delivered yet", events, err)
	}
	if bootstrap == nil {
		t.Fatal("bootstrap = nil, want the original message recovered")
	}
	if got, want := relaytest.TextOf(bootstrap.Data.Message), "seed-data"; got != want {
		t.Errorf("recovered bootstrap text = %q, want %q", got, want)
	}
}

// pollTask waits until the task store holds task id in state want, and returns it.
func pollTask(t *testing.T, h *serverRequestHandler, id a2a.TaskID, want a2a.TaskState) *a2a.Task {
	t.Helper()
	var last *a2a.Task
	pollUntil(t, func() (bool, string) {
		task, err := storedTask(context.Background(), h, id)
		// The task store gets the task just after the event log records its first reply.
		if err != nil && !errors.Is(err, a2a.ErrTaskNotFound) {
			t.Fatalf("GetTask: %v", err)
		}
		if err == nil {
			last = task
		}
		return err == nil && task.Status.State == want, fmt.Sprintf("GetTask never reached state %q, last seen: %+v", want, last)
	})
	return last
}

// pollSessionState waits until session id is in state want, since a session terminates after its caller was answered.
func pollSessionState(t *testing.T, store *sqlSessionStore, id, want string) *sessionRow {
	t.Helper()
	return pollSession(t, store, id, "state "+want, func(row *sessionRow) bool { return row.state == want })
}

// pollOwnerPod waits until session id's owner is want, since a relay loop claims and releases sessions in the background.
func pollOwnerPod(t *testing.T, store *sqlSessionStore, id, want string) *sessionRow {
	t.Helper()
	return pollSession(t, store, id, "owner "+want, func(row *sessionRow) bool { return row.ownerPod == want })
}

// pollTaskIDForSession waits until session sessionID's current task has a recorded status, and returns its ID.
func pollTaskIDForSession(t *testing.T, store *sqlSessionStore, el eventlog.EventLog, sessionID string) a2a.TaskID {
	t.Helper()
	var taskID a2a.TaskID
	pollUntil(t, func() (bool, string) {
		s, _, ok, err := loadServerSession(context.Background(), store, el, &recordingRecorder{}, sessionID)
		if err != nil {
			t.Fatalf("loadServerSession: %v", err)
		}
		if !ok {
			return false, fmt.Sprintf("session %s never got a task id", sessionID)
		}
		status, _, err := logStatus(s.ss, context.Background(), a2a.TaskID(s.taskID), s.ownerAgent)
		taskID = a2a.TaskID(s.taskID)
		return err == nil && status.Phase == relay.PhaseTask, fmt.Sprintf("session %s never got a task id", sessionID)
	})
	return taskID
}

// newServerSession durably creates a brand-new session of agent owned by (podName, podUID), stamping bootstrap with the task ID it assigns.
func newServerSession(ctx context.Context, store *sqlSessionStore, el eventlog.EventLog, agent, podName, podUID string, bootstrap *hop.Envelope) (*testSession, error) {
	sessionID := a2a.NewContextID()
	bootstrap.TaskID = a2a.NewTaskID()
	if bootstrap.StepID == "" {
		// The first message's step names its delivery and the task store's acceptance of it, as newBootstrap gives it one.
		bootstrap.StepID = uuid.NewString()
	}
	if err := store.CreateSession(ctx, sessionID, string(bootstrap.TaskID), agent, "", podName, podUID, bootstrap); err != nil {
		return nil, err
	}
	row, err := store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return &testSession{sessionRow: row, ss: testSessions(nil, el, store, "", ""), tasks: &recordingRecorder{}}, nil
}

// testSession is what a test passes to the functions a holder runs: the manager, the recorder and the session's row.
type testSession struct {
	*sessionRow
	ss    *SessionsManager
	tasks Recorder
}

// loadServerSession builds the session of sessionID as a holder does, or reports that it has no row.
func loadServerSession(ctx context.Context, store *sqlSessionStore, el eventlog.EventLog, tasks Recorder, sessionID string) (*testSession, *hop.Envelope, bool, error) {
	row, err := store.GetSession(ctx, sessionID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	return &testSession{sessionRow: row, ss: testSessions(nil, el, store, "", ""), tasks: tasks}, row.message, true, nil
}

// testSessions returns the sessions of a test process with these collaborators, which nothing waits for when the test ends.
func testSessions(c *controller.Controller, el eventlog.EventLog, store *sqlSessionStore, podName, podUID string) *SessionsManager {
	return &SessionsManager{backend: backend{relayer: relay.Relayer{Controller: c, Log: el}, store: store}, active: map[string]context.CancelFunc{}, podName: podName, podUID: podUID, wake: make(chan struct{}, 1), wakeEnd: make(chan struct{}, 1), drain: make(chan struct{})}
}

// newTestSessions is testSessions whose holders stop retrying when the test ends, and which waits for them before the test's database closes.
func newTestSessions(t *testing.T, c *controller.Controller, el eventlog.EventLog, store *sqlSessionStore, podName, podUID string) *SessionsManager {
	t.Helper()
	ss := testSessions(c, el, store, podName, podUID)
	t.Cleanup(func() {
		// A holder retrying a store the test left down stops waiting, as it does on a draining replica.
		ss.StartDrain()
		pollUntil(t, func() (bool, string) {
			return ss.Active() == 0, fmt.Sprintf("%d session(s) still held after the test finished, so a background goroutine never ended", ss.Active())
		})
	})
	return ss
}

// derivedState returns the state of agent's task taskID as its session's log records it.
func derivedState(ctx context.Context, store *sqlSessionStore, el eventlog.EventLog, taskID a2a.TaskID, agent string) (a2a.TaskState, error) {
	state, _, err := logTaskState(testSessions(nil, el, store, "", ""), ctx, taskID, agent)
	return state, err
}

// resumeHeld drives session id, which the test made ss's process own, as the replica that owns the session does.
func resumeHeld(t *testing.T, ss *SessionsManager, id string, tasks Recorder) {
	t.Helper()
	row, err := ss.store.GetSession(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	// A holder claims the row from its own owner incarnation, which leaves the row as it was.
	go ss.drive(context.Background(), id, op{kind: opTakeOver, tasks: tasks, ownerUID: row.ownerUID})
}

// releaseRow clears session id's owner whatever the session still needs, as a test that plays a holder does.
func releaseRow(t *testing.T, store *sqlSessionStore, id string) {
	t.Helper()
	if _, err := store.db.Exec("UPDATE checkpointd_sessions SET owner_pod = '', owner_uid = '' WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
}

// TestPublishAccept_PublishesBeforeAgentRuns confirms each turn's task is published as started before the agent runs, under the ID checkpointd assigned.
func TestPublishAccept_PublishesBeforeAgentRuns(t *testing.T) {
	pub := &recordingRecorder{}
	var calls int
	var atCall [][]published
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		calls++
		atCall = append(atCall, pub.snapshot())
		if calls == 1 {
			return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting"), nil
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: pub}

	first := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	first.ContextID = "ctx-1"
	result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: first})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage result is %T, want *a2a.Task", result)
	}
	if want := []published{{task.ID, a2a.TaskStateSubmitted}}; !slices.Equal(atCall[0], want) {
		t.Errorf("published before the first turn = %v, want %v", atCall[0], want)
	}

	next := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("more"))
	next.TaskID = task.ID
	if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: next}); err != nil {
		t.Fatalf("SendMessage continuation: %v", err)
	}
	if got := atCall[1][len(atCall[1])-1]; got != (published{task.ID, a2a.TaskStateWorking}) {
		t.Errorf("last publish before the continuation turn = %v, want task %s working", got, task.ID)
	}
	want := []published{{task.ID, a2a.TaskStateSubmitted}, {task.ID, a2a.TaskStateInputRequired}, {task.ID, a2a.TaskStateWorking}, {task.ID, a2a.TaskStateCompleted}}
	if got := pub.snapshot(); !slices.Equal(got, want) {
		t.Errorf("published %v, want %v", got, want)
	}
}

// TestPublishAccept_FailureRejectsTheSend confirms a send kagent does not accept never reaches the agent and ends rejected, which publishes nothing.
func TestPublishAccept_FailureRejectsTheSend(t *testing.T) {
	pub := &recordingRecorder{err: fmt.Errorf("creating task: %w", errDispatchExpired)}
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if relaytest.TextOf(relaytest.InMessage(in)) == "hi" {
			t.Error("the agent ran for a send kagent did not accept")
		}
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: pub}

	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	msg.ContextID = "ctx-1"
	if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg}); err == nil {
		t.Fatal("SendMessage succeeded, want the publish error")
	}
	sess, err := store.GetSession(context.Background(), "ctx-1")
	if err != nil || sess.ownerPod != "" {
		t.Fatalf("session of the rejected send's context = %+v, %v, want it released", sess, err)
	}
	if got, err := derivedState(context.Background(), store, el, a2a.TaskID(sess.taskID), "a"); err != nil || got != a2a.TaskStateRejected {
		t.Errorf("rejected task = %+v, %v, want it rejected", got, err)
	}
	if row, err := store.SessionTask(context.Background(), a2a.TaskID(sess.taskID)); err != nil || !row.ended {
		t.Errorf("task row = %+v, %v, want it ended with nothing to publish", row, err)
	}
	if got := pub.snapshot(); len(got) != 0 {
		t.Errorf("published %v, want nothing for a task kagent refused", got)
	}
	// The rejected task stays the context's ended task, and the context then takes a new task in the same session.
	setRecorderErr(pub, nil)
	next, err := sendInContext(t, h, "next")
	if err != nil || next.ContextID != "ctx-1" || next.Status.State != a2a.TaskStateCompleted || !slices.Equal(storedInputs(t, h, next.ID), []string{"next"}) {
		t.Fatalf("next task = %+v, %v, want it completed in the same session answering only next", next, err)
	}
}

// TestPublishAccept_UnfinishedTaskFails confirms a task kagent holds as started is published as failed when its first agent answers with a message instead of a task.
func TestPublishAccept_UnfinishedTaskFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply func(in *hop.Envelope) *hop.Envelope
	}{
		{"bare message", func(in *hop.Envelope) *hop.Envelope { return relaytest.ReplyFrom(in, "a", "", "just a message") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub := &recordingRecorder{}
			var assigned a2a.TaskID
			a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				assigned = in.TaskID
				return tc.reply(in), nil
			}}
			c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
			h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: pub}

			msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
			msg.ContextID = "ctx-1"
			_, _ = h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
			want := []published{{assigned, a2a.TaskStateSubmitted}, {assigned, a2a.TaskStateFailed}}
			if got := pub.snapshot(); !slices.Equal(got, want) {
				t.Errorf("published %v, want %v", got, want)
			}
		})
	}
}

// TestPublishCancel_PublishesCanceled confirms canceling a task publishes it as canceled, so kagent's gateway sees the cancellation settle.
func TestPublishCancel_PublishesCanceled(t *testing.T) {
	pub := &recordingRecorder{}
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-0", "uid-0"), recorder: pub}

	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	msg.ContextID = "ctx-1"
	result, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task := result.(*a2a.Task)
	canceled := cancelInBackground(h, task.ID)
	pollCancelRequested(t, h, task.ID)
	// A salvage pass serves the request in a relay loop of its own, which must finish before the test closes the store.
	// A release wakes this process's cancellation loop too, so either pass may be the one that serves the request, and what follows checks that it was served.
	if _, err := h.sessions.ServeCancellations(context.Background(), h.tasks()); err != nil {
		t.Fatalf("ServeCancellations: %v", err)
	}
	if r := awaitCancel(t, canceled); r.err != nil {
		t.Fatalf("CancelTask: %v", r.err)
	}
	pollCancelServed(t, h, task.ContextID, task.ID)
	got := pub.snapshot()
	if last := got[len(got)-1]; last != (published{task.ID, a2a.TaskStateCanceled}) {
		t.Errorf("last publish = %v, want task %s canceled (all: %v)", last, task.ID, got)
	}
}

// TestPublishAccept_RejectedNextTaskEnds confirms a context's next task that kagent rejects ends rejected without running, and the context takes a later task.
func TestPublishAccept_RejectedNextTaskEnds(t *testing.T) {
	pub := &recordingRecorder{}
	var inputs []string
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		inputs = append(inputs, relaytest.TextOf(relaytest.InMessage(in)))
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-0", "uid-0"), recorder: pub}
	if _, err := sendInContext(t, h, "one"); err != nil {
		t.Fatal(err)
	}

	pub.mu.Lock()
	pub.err = errDispatchExpired
	pub.mu.Unlock()
	if _, err := sendInContext(t, h, "rejected"); err == nil {
		t.Fatal("a send kagent rejected succeeded")
	}
	ctx := context.Background()
	sess, err := store.GetSession(ctx, "ctx-1")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := derivedState(ctx, store, el, a2a.TaskID(sess.taskID), "a"); err != nil || got != a2a.TaskStateRejected {
		t.Errorf("rejected task = %+v, %v, want it rejected", got, err)
	}

	// A refusal answers before the holder released the session, which a client sees as the session being busy until then.
	pollOwnerPod(t, store, "ctx-1", "")
	pub.mu.Lock()
	pub.err = nil
	pub.mu.Unlock()
	if next, err := sendInContext(t, h, "two"); err != nil || next.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task after the rejected one = %+v, %v, want it completed", next, err)
	}
	if !slices.Equal(inputs, []string{"one", "two"}) {
		t.Errorf("the agent got %v, want only the accepted tasks", inputs)
	}
}

// TestPublishAccept_ResumeAsksAgain confirms a resumed session whose task kagent may not have accepted asks kagent again, and runs the task only once accepted.
func TestPublishAccept_ResumeAsksAgain(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(map[bool]string{true: "accepted", false: "rejected"}[accepted], func(t *testing.T) {
			pub := &recordingRecorder{}
			if !accepted {
				pub.err = errDispatchExpired
			}
			ran := false
			a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				ran = true
				return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
			}}
			c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
			ctx := context.Background()
			msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
			msg.ContextID = "ctx-1"
			bootstrap := newBootstrap("a", msg)
			bootstrap.TaskID = a2a.NewTaskID()
			// The replica that created the session crashed before kagent answered.
			if err := store.CreateSession(ctx, "ctx-1", string(bootstrap.TaskID), "a", "", "pod-0", "uid-0", bootstrap); err != nil {
				t.Fatal(err)
			}

			resumeHeld(t, newTestSessions(t, c, el, store, "pod-0", "uid-0"), "ctx-1", pub)
			pollOwnerPod(t, store, "ctx-1", "")
			if !accepted {
				if got, err := derivedState(ctx, store, el, bootstrap.TaskID, "a"); err != nil || got != a2a.TaskStateRejected {
					t.Errorf("rejected task = %+v, %v, want it rejected", got, err)
				}
				if ran {
					t.Error("the agent ran for a task kagent rejected")
				}
				return
			}
			want := []published{{bootstrap.TaskID, a2a.TaskStateSubmitted}, {bootstrap.TaskID, a2a.TaskStateCompleted}}
			if got := pub.snapshot(); !ran || !slices.Equal(got, want) {
				t.Errorf("agent ran %v and published %v, want it run after %v", ran, got, want)
			}
		})
	}
}

// TestPublishAccept_ResumeAsksAgainForNextTask confirms a resumed session whose next task kagent may not have accepted asks kagent again, and runs the task only once accepted.
func TestPublishAccept_ResumeAsksAgainForNextTask(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(map[bool]string{true: "accepted", false: "rejected"}[accepted], func(t *testing.T) {
			pub := &recordingRecorder{}
			var inputs []string
			a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
				inputs = append(inputs, relaytest.TextOf(relaytest.InMessage(in)))
				return relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done"), nil
			}}
			c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
			h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "pod-0", "uid-0"), recorder: pub}
			if _, err := sendInContext(t, h, "one"); err != nil {
				t.Fatal(err)
			}
			pollOwnerPod(t, store, "ctx-1", "")

			ctx := context.Background()
			msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("two"))
			msg.ContextID = "ctx-1"
			bootstrap := newBootstrap("a", msg)
			bootstrap.TaskID = a2a.NewTaskID()
			// The replica that recorded the next task crashed before kagent answered.
			if claimed, err := store.ClaimSession(ctx, "ctx-1", "pod-0", "uid-0"); err != nil || !claimed {
				t.Fatalf("ClaimSession = %v, %v", claimed, err)
			}
			if err := store.StartSessionTask(ctx, "ctx-1", string(bootstrap.TaskID), bootstrap); err != nil {
				t.Fatal(err)
			}
			if !accepted {
				pub.mu.Lock()
				pub.err = errDispatchExpired
				pub.mu.Unlock()
			}

			resumeHeld(t, newTestSessions(t, c, el, store, "pod-0", "uid-0"), "ctx-1", pub)
			pollOwnerPod(t, store, "ctx-1", "")
			if !accepted {
				if got, err := derivedState(ctx, store, el, bootstrap.TaskID, "a"); err != nil || got != a2a.TaskStateRejected {
					t.Errorf("rejected task = %+v, %v, want it rejected", got, err)
				}
				if !slices.Equal(inputs, []string{"one"}) {
					t.Errorf("the agent got %v, want only the accepted task", inputs)
				}
				return
			}
			got := pub.snapshot()
			want := []published{{bootstrap.TaskID, a2a.TaskStateSubmitted}, {bootstrap.TaskID, a2a.TaskStateCompleted}}
			if !slices.Equal(inputs, []string{"one", "two"}) || !slices.Equal(got[len(got)-2:], want) {
				t.Errorf("the agent got %v and the last publishes were %v, want the next task run after %v", inputs, got, want)
			}
		})
	}
}

// lossyRecorder drops every publish, as if each was lost to a crash.
type lossyRecorder struct{ recordingRecorder }

func (p *lossyRecorder) Publish(context.Context, string, string, *a2a.Message, *a2a.TaskStatusUpdateEvent, []*a2a.Artifact) error {
	return nil
}

func (p *lossyRecorder) Withdraw(context.Context, string, string, *a2a.Message, string) error {
	return nil
}

// TestTaskRecorderSync_RepublishesRecordedStatus confirms a resumed session publishes its task's recorded status again, and its final status whatever the session logged since.
func TestTaskRecorderSync_RepublishesRecordedStatus(t *testing.T) {
	ctx := context.Background()
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.TaskReply(in, "a", "", a2a.TaskStateInputRequired, "waiting"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: &lossyRecorder{}}
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("hi"))
	msg.ContextID = "ctx-1"
	result, err := h.SendMessage(ctx, &a2a.SendMessageRequest{Message: msg})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	task := result.(*a2a.Task)
	sessionID := task.ContextID

	pub := &recordingRecorder{}
	s, _, _, err := loadServerSession(ctx, store, el, pub, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	// A crash before the session recorded the publish leaves the status to publish again.
	if err := store.MarkSynced(ctx, sessionID, 0, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := syncTasks(ctx, s.ss.backend, s.tasks, s.sessionRow); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got, want := pub.snapshot(), []published{{task.ID, a2a.TaskStateInputRequired}}; !slices.Equal(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}

	// The task's next turn starts, which settle never syncs before the turn answers.
	next := &hop.Envelope{From: relay.CheckpointdIdentity, To: "a", TaskID: task.ID, StepID: "step-next", Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("more")), Type: hop.DataTypeMessage}}
	if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: relay.ActorID(sessionID, "a"), AgentId: "a", SessionId: sessionID, Steps: []*proto.Step{relay.InputStep(mustJSON(t, next))}, State: proto.State_STATE_PENDING}); err != nil {
		t.Fatal(err)
	}
	pub = &recordingRecorder{}
	s.tasks = pub

	// A final status is published again whatever the session logged since.
	// The relay loop ends the canceled task once its first agent answers the turn that was running, and crashes before it records the end.
	if err := store.RequestCancel(ctx, task.ID, sessionID); err != nil {
		t.Fatal(err)
	}
	answer := relaytest.TaskReply(next, "a", "", a2a.TaskStateInputRequired, "waiting")
	if _, err := el.Append(ctx, &proto.StepEvent{ConversationId: relay.ActorID(sessionID, "a"), SessionId: sessionID, Steps: []*proto.Step{relaytest.TextStep(mustJSON(t, answer))}, State: proto.State_STATE_COMPLETED}); err != nil {
		t.Fatal(err)
	}
	if err := s.ss.relayer.AppendRecord(ctx, s.relaySession(), relay.Record{TaskEnded: task.ID, State: a2a.TaskStateCanceled}); err != nil {
		t.Fatal(err)
	}
	if _, err := syncTasks(ctx, s.ss.backend, s.tasks, s.sessionRow); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got, want := pub.snapshot(), []published{{task.ID, a2a.TaskStateCanceled}}; !slices.Equal(got, want) {
		t.Errorf("published %v, want %v", got, want)
	}
}

// TestRecordTaskStatus_CallToAnotherAgentIsNoStatusMessage confirms the first agent's request to another agent never reaches the task store as the task's status message.
func TestRecordTaskStatus_CallToAnotherAgentIsNoStatusMessage(t *testing.T) {
	pub := &messageRecorder{}
	var assigned a2a.TaskID
	a := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		if in.From == relay.CheckpointdIdentity {
			assigned = in.TaskID
			return relaytest.TaskReply(in, "a", "a", a2a.TaskStateWorking, "thinking"), nil
		}
		if in.From == "a" {
			return &hop.Envelope{From: "a", To: "b", Correlation: "call-1", StepID: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
		}
		// The real harness keeps the assigned ID from its invocation's spawn input.
		reply := relaytest.TaskReply(in, "a", "", a2a.TaskStateCompleted, "done")
		reply.Data.Task.ID = assigned
		return reply, nil
	}}
	b := &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return relaytest.ReplyFrom(in, "b", "a", "helped"), nil
	}}
	c, el, store := newTestServerController(t, map[string]harness.Harness{"a": a, "b": b})
	h := &serverRequestHandler{agent: "a", sessions: newTestSessions(t, c, el, store, "", ""), recorder: pub}
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work"))
	msg.ContextID = "ctx-1"
	if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: msg}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if got := pub.texts(); !slices.Equal(got, []string{"thinking", "done"}) {
		t.Errorf("published status messages %q, want only the agent's own reports, with nothing for its call to b", got)
	}
}

// messageRecorder is a recordingRecorder that also remembers the text of each published task's status message.
type messageRecorder struct {
	recordingRecorder
	statuses []string
}

func (r *messageRecorder) Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error {
	var text string
	if m := update.Status.Message; m != nil && len(m.Parts) > 0 {
		text = m.Parts[0].Text()
	}
	r.mu.Lock()
	r.statuses = append(r.statuses, text)
	r.mu.Unlock()
	return r.recordingRecorder.Publish(ctx, sessionID, agent, input, update, artifacts)
}

func (r *messageRecorder) texts() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.statuses)
}

// TestAccept_TransientErrorIsRetried confirms a task store error other than its refusal leaves the task to be asked about again, and the send completes once the store answers.
func TestAccept_TransientErrorIsRetried(t *testing.T) {
	pub := &recordingRecorder{}
	h := newTestHandler(t, map[string]harness.Harness{"a": echoAgent()})
	h.recorder = pub
	setRecorderErr(pub, errors.New("task store unavailable"))
	done := make(chan struct{})
	var task *a2a.Task
	var err error
	go func() {
		defer close(done)
		task, err = sendInContext(t, h, "one")
	}()
	taskID := pollSessionTask(t, h, "ctx-1")
	select {
	case <-done:
		t.Fatalf("send = %+v, %v while the store is unavailable, want it waiting", task, err)
	case <-time.After(200 * time.Millisecond):
	}
	setRecorderErr(pub, nil)
	<-done
	if err != nil || task.ID != taskID || task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("send = %+v, %v, want task %s completed", task, err, taskID)
	}
}

// TestAdmit_IsTheOnlyGate confirms the task store is asked about a client's message only by drive, before any attempt, that only that path records the store's answer, and that the answer is read only to ask again or to hand the relay an accepted message.
// The relay delivers only the message it is handed, which the relay package's TestDeliverable_IsTheOnlyDelivery checks.
func TestAdmit_IsTheOnlyGate(t *testing.T) {
	only := map[string]map[string]bool{
		// The task store's approval is asked in one place, which only drive reaches.
		"Accept":       {"acceptInput": true},
		"acceptInput":  {"admitPending": true},
		"admitPending": {"drive": true},
		// The store's answer is recorded only where it is asked for.
		"Admit": {"acceptInput": true},
		// A follow-up becomes the session's message only where it is recorded.
		"RecordMessage": {"recordInput": true},
		// The answer is read only to skip a message already asked about, or to hand the relay an accepted one.
		"admission": {"admitPending": true, "attempts": true},
	}
	forEachFunc(t, func(fset *token.FileSet, file string, fn *ast.FuncDecl) {
		if file == "sessionstore.go" {
			// The store reads and writes the row's columns, which is no delivery.
			return
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			var name string
			switch n := n.(type) {
			case *ast.CallExpr:
				switch f := n.Fun.(type) {
				case *ast.SelectorExpr:
					name = f.Sel.Name
				case *ast.Ident:
					name = f.Name
				}
				if _, guarded := only[name]; !guarded || name == "admission" {
					return true
				}
			case *ast.SelectorExpr:
				if n.Sel.Name != "admission" {
					return true
				}
				name = "admission"
			default:
				return true
			}
			if !only[name][fn.Name.Name] {
				t.Errorf("%s: %s uses %s, which only %v may, so a client's message could reach an agent the task store never accepted", fset.Position(n.Pos()), fn.Name.Name, name, keys(only[name]))
			}
			return true
		})
	})
}

// keys returns the keys of m in order.
func keys(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// TestHelpers_TakeNoManager confirms every function of the package that isn't a SessionsManager method takes a backend instead of the manager.
// So no helper can change the manager's holders, claims or retries, and the manager's failure cases are all in its own methods.
func TestHelpers_TakeNoManager(t *testing.T) {
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		if fn.Recv != nil {
			return
		}
		for _, field := range fn.Type.Params.List {
			if star, ok := field.Type.(*ast.StarExpr); ok {
				if id, ok := star.X.(*ast.Ident); ok && id.Name == "SessionsManager" {
					t.Errorf("%s: %s takes the SessionsManager, which only its own methods may use, so it should take a backend", fset.Position(field.Pos()), fn.Name.Name)
				}
			}
		}
	})
}

// TestContexts_CutOnlyInDrive confirms the package makes no root context, and cuts its caller's cancellation only in drive, since a holder outlives its request or sweep, and where an attempt's teardown must outlive End's interrupt.
func TestContexts_CutOnlyInDrive(t *testing.T) {
	cuts := map[string]bool{"drive": true, "attempts": true}
	forEachFunc(t, func(fset *token.FileSet, _ string, fn *ast.FuncDecl) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "context" {
				return true
			}
			switch sel.Sel.Name {
			case "Background", "TODO":
				t.Errorf("%s: %s makes a root context, which drops its caller's, so it should take ctx", fset.Position(call.Pos()), fn.Name.Name)
			case "WithoutCancel":
				if !cuts[fn.Name.Name] {
					t.Errorf("%s: %s cuts its caller's cancellation, which only drive or an attempt's teardown may", fset.Position(call.Pos()), fn.Name.Name)
				}
			}
			return true
		})
	})
}

// logStatus returns the status of agent's task taskID as the session's log and tables record it, and the task's session, which the tests compare what they read against.
func logStatus(ss *SessionsManager, ctx context.Context, taskID a2a.TaskID, agent string) (relay.Status, string, error) {
	t, sess, err := ss.task(ctx, taskID, agent)
	if err != nil {
		return relay.Status{}, "", err
	}
	status, _, err := ss.relayer.TaskStatus(ctx, sess.relaySession(), taskID)
	if err != nil {
		return relay.Status{}, "", err
	}
	return withTableEnds(status, t, sess, taskID), t.sessionID, nil
}

// logTaskState returns the state of agent's task taskID as logStatus derives it, and the task's session.
func logTaskState(ss *SessionsManager, ctx context.Context, taskID a2a.TaskID, agent string) (a2a.TaskState, string, error) {
	status, sessionID, err := logStatus(ss, ctx, taskID, agent)
	if err != nil {
		return "", "", err
	}
	return status.State(), sessionID, nil
}

// TestServerRequestHandler_LostActorEndsSession confirms a task whose called agent's actor is lost for good fails at once, its session ends, and the context takes no more messages.
func TestServerRequestHandler_LostActorEndsSession(t *testing.T) {
	a := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return &hop.Envelope{From: "a", To: "b", Correlation: in.StepID, Data: hop.Data{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("help")), Type: hop.DataTypeMessage}}, nil
	}}}
	var turns atomic.Int32
	b := &relaytest.FakeDeleterHarness{FakeHarness: &relaytest.FakeHarness{Respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		turns.Add(1)
		return nil, fmt.Errorf("resuming b's actor: %w", harness.ErrActorLost)
	}}}
	h := newTestHandler(t, map[string]harness.Harness{"a": a, "b": b})
	task, err := sendInContext(t, h, "work")
	if err != nil || task.Status.State != a2a.TaskStateFailed {
		t.Fatalf("send = %+v, %v, want the task failed, since an actor it needs is lost", task, err)
	}
	pollSessionState(t, h.sessions.store, "ctx-1", sessionStateTerminated)
	if n := turns.Load(); n != 1 {
		t.Errorf("b was tried %d times, want once, since a lost actor never runs again", n)
	}
	if len(a.DeletedActors()) == 0 {
		t.Error("the ended session's actors were never deleted")
	}
	if _, err := sendInContext(t, h, "again"); !errors.Is(err, a2a.ErrUnsupportedOperation) {
		t.Errorf("a message to the ended context = %v, want it refused", err)
	}
}
