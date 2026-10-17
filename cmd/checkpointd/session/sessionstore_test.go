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
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay/relaytest"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/hop"
)

// hopMessage returns d's turn content: the bare Message a hop carries, or
// its Task's Status.Message when d is Task-shaped instead.
func hopMessage(d hop.Data) *a2a.Message {
	if d.Task != nil {
		return d.Task.Status.Message
	}
	return d.Message
}

func TestSessionStore_CreateGetTerminateSession(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "pod-1", "uid-1", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.state != sessionStateRunning {
		t.Errorf("GetSession state = %q, want %q", row.state, sessionStateRunning)
	}
	// CreateSession/GetSession must round-trip the bootstrap message itself,
	// not just the session's owner and state columns.
	if got := relaytest.TextOf(hopMessage(row.message.Data)); got != "seed" {
		t.Errorf("GetSession bootstrap text = %q, want %q", got, "seed")
	}
	if row.ownerAgent != "agent-a" {
		t.Errorf("GetSession ownerAgent = %q, want %q", row.ownerAgent, "agent-a")
	}
	if row.ownerPod != "pod-1" {
		t.Errorf("GetSession ownerPod = %q, want %q", row.ownerPod, "pod-1")
	}

	if err := ts.TerminateSession(ctx, "session-1"); err != nil {
		t.Fatalf("TerminateSession: %v", err)
	}
	row, err = ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession after terminate: %v", err)
	}
	if row.state != sessionStateTerminated {
		t.Errorf("GetSession state after terminate = %q, want %q", row.state, sessionStateTerminated)
	}

	// Idempotent: terminating an already-terminated session is a no-op, not
	// an error, so a resumed relay loop reaching its end again after a
	// crash doesn't fail on it.
	if err := ts.TerminateSession(ctx, "session-1"); err != nil {
		t.Errorf("TerminateSession (again): %v, want nil", err)
	}
}

// TestSessionStore_MarkTerminating confirms a RUNNING session transitions
// to TERMINATING, and a stale MarkTerminating call can never move an
// already-TERMINATED session backward.
func TestSessionStore_MarkTerminating(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "pod-1", "uid-1", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := ts.MarkTerminating(ctx, "session-1"); err != nil {
		t.Fatalf("MarkTerminating: %v", err)
	}
	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.state != sessionStateTerminating {
		t.Errorf("GetSession state = %q, want %q", row.state, sessionStateTerminating)
	}

	if err := ts.TerminateSession(ctx, "session-1"); err != nil {
		t.Fatalf("TerminateSession: %v", err)
	}

	// A late/duplicate MarkTerminating must stay a no-op here, not move the
	// session back out of TERMINATED.
	if _, err := ts.MarkTerminating(ctx, "session-1"); err != nil {
		t.Fatalf("MarkTerminating (after terminate): %v, want nil (no-op)", err)
	}
	row, err = ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession after late MarkTerminating: %v", err)
	}
	if row.state != sessionStateTerminated {
		t.Errorf("GetSession state after late MarkTerminating = %q, want still %q", row.state, sessionStateTerminated)
	}
}

func TestSessionStore_GetSession_NotFound(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	if _, err := ts.GetSession(context.Background(), "never-created"); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("GetSession for an id never created: err = %v, want sql.ErrNoRows", err)
	}
}

// TestSessionStore_CreateSession_DuplicateIDFails confirms id collisions
// are caught structurally, via the primary key.
func TestSessionStore_CreateSession_DuplicateIDFails(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "dup", "task-dup", "agent-a", "", "pod-1", "uid-1", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	err := ts.CreateSession(ctx, "dup", "task-dup", "agent-b", "", "pod-1", "uid-1", bootstrap)
	if err == nil {
		t.Fatal("CreateSession with a duplicate id = nil error, want one")
	}
	if !errors.Is(err, errDuplicateSessionID) {
		t.Errorf("CreateSession with a duplicate id: err = %v, want it to wrap errDuplicateSessionID", err)
	}
}

// TestSessionStore_CreateSession_DuplicateTaskIDFails confirms two sessions cannot reserve one task ID.
func TestSessionStore_CreateSession_DuplicateTaskIDFails(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-dup", "agent-a", "", "pod-1", "uid-1", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	err := ts.CreateSession(ctx, "session-2", "task-dup", "agent-b", "", "pod-1", "uid-1", bootstrap)
	if !errors.Is(err, errDuplicateSessionID) {
		t.Errorf("CreateSession with a duplicate task id: err = %v, want it to wrap errDuplicateSessionID", err)
	}
}

// TestSessionStore_CreateSession_CanceledContextIsNotDuplicate confirms a
// non-collision failure.
func TestSessionStore_CreateSession_CanceledContextIsNotDuplicate(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	err := ts.CreateSession(ctx, "canceled", "task-canceled", "agent-a", "", "pod-1", "uid-1", bootstrap)
	if err == nil {
		t.Fatal("CreateSession with an already-canceled context = nil error, want one")
	}
	if errors.Is(err, errDuplicateSessionID) {
		t.Errorf("CreateSession with an already-canceled context misclassified as errDuplicateSessionID: %v", err)
	}
}

// TestSessionStore_ClaimSession_SucceedsWhenUnowned confirms a session
// created with no owner (or already released back to "") can be claimed.
func TestSessionStore_ClaimSession_SucceedsWhenUnowned(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "", "", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	claimed, err := ts.ClaimSession(ctx, "session-1", "pod-1", "uid-1")
	if err != nil {
		t.Fatalf("ClaimSession: %v", err)
	}
	if !claimed {
		t.Fatal("ClaimSession on an unowned session = false, want true")
	}
	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-1" {
		t.Errorf("GetSession ownerPod after claim = %q, want %q", row.ownerPod, "pod-1")
	}
}

// TestSessionStore_ClaimSession_FailsWhenAlreadyOwned confirms the CAS
// refuses to hand off a session that's already owned, by anyone -- including
// the same instance trying again -- without mutating the row.
func TestSessionStore_ClaimSession_FailsWhenAlreadyOwned(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "pod-1", "uid-1", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	claimed, err := ts.ClaimSession(ctx, "session-1", "pod-2", "uid-2")
	if err != nil {
		t.Fatalf("ClaimSession: %v", err)
	}
	if claimed {
		t.Fatal("ClaimSession on an already-owned session = true, want false")
	}
	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-1" {
		t.Errorf("GetSession ownerPod after a failed claim = %q, want unchanged %q", row.ownerPod, "pod-1")
	}
}

// TestSessionStore_ClaimOrphanedSession_SucceedsWhenUIDMatches confirms the
// salvage/restamp CAS succeeds and rewrites both owner fields when the
// currently recorded owner_uid still matches what the caller expected.
func TestSessionStore_ClaimOrphanedSession_SucceedsWhenUIDMatches(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "pod-a", "uid-old", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	claimed, err := ts.ClaimOrphanedSession(ctx, "session-1", "pod-b", "uid-new", "uid-old")
	if err != nil {
		t.Fatalf("ClaimOrphanedSession: %v", err)
	}
	if !claimed {
		t.Fatal("ClaimOrphanedSession with a matching expected uid = false, want true")
	}
	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-b" || row.ownerUID != "uid-new" {
		t.Errorf("GetSession after claim = (%q, %q), want (%q, %q)", row.ownerPod, row.ownerUID, "pod-b", "uid-new")
	}
}

// TestSessionStore_ClaimOrphanedSession_FailsWhenUIDStale confirms the CAS
// refuses to hand off a session whose currently recorded owner_uid no
// longer matches what the caller expected, leaving the row untouched.
func TestSessionStore_ClaimOrphanedSession_FailsWhenUIDStale(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "pod-a", "uid-old", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	claimed, err := ts.ClaimOrphanedSession(ctx, "session-1", "pod-b", "uid-new", "wrong-expected-uid")
	if err != nil {
		t.Fatalf("ClaimOrphanedSession: %v", err)
	}
	if claimed {
		t.Fatal("ClaimOrphanedSession with a stale expected uid = true, want false")
	}
	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-a" || row.ownerUID != "uid-old" {
		t.Errorf("GetSession after a failed claim = (%q, %q), want unchanged (%q, %q)", row.ownerPod, row.ownerUID, "pod-a", "uid-old")
	}
}

// TestSessionStore_ClaimOrphanedSession_OnlyOneOfTwoRacingClaimsSucceeds is
// the concurrency guarantee the whole salvage design leans on: two
// instances racing to claim the same apparently-orphaned session must never
// both succeed.
func TestSessionStore_ClaimOrphanedSession_OnlyOneOfTwoRacingClaimsSucceeds(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-session-1", "agent-a", "", "pod-a", "uid-old", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	results := make(chan bool, 2)
	var wg sync.WaitGroup
	for _, cand := range []struct{ pod, uid string }{{"pod-b", "uid-b"}, {"pod-c", "uid-c"}} {
		wg.Add(1)
		go func(pod, uid string) {
			defer wg.Done()
			claimed, err := ts.ClaimOrphanedSession(ctx, "session-1", pod, uid, "uid-old")
			if err != nil {
				t.Errorf("ClaimOrphanedSession(%s, %s): %v", pod, uid, err)
				return
			}
			results <- claimed
		}(cand.pod, cand.uid)
	}
	wg.Wait()
	close(results)

	successes := 0
	for r := range results {
		if r {
			successes++
		}
	}
	if successes != 1 {
		t.Errorf("racing ClaimOrphanedSession calls: %d succeeded, want exactly 1", successes)
	}

	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if row.ownerPod != "pod-b" && row.ownerPod != "pod-c" {
		t.Errorf("GetSession after racing claims: ownerPod = %q, want either pod-b or pod-c (whichever won)", row.ownerPod)
	}
}

// TestSessionStore_ListDistinctActiveOwners_ExcludesUnownedAndTerminal
// confirms only non-terminal, currently-owned sessions' (owner_pod,
// owner_uid) pairs are returned -- unowned (released) and TERMINATED rows
// must never contribute one, regardless of which instance is running the
// sweep.
func TestSessionStore_ListDistinctActiveOwners_ExcludesUnownedAndTerminal(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")

	if err := ts.CreateSession(ctx, "owned-running", "task-owned-running", "agent-a", "", "pod-a", "uid-a", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := ts.CreateSession(ctx, "owned-terminating", "task-owned-terminating", "agent-a", "", "pod-b", "uid-b", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := ts.MarkTerminating(ctx, "owned-terminating"); err != nil {
		t.Fatalf("MarkTerminating: %v", err)
	}
	if err := ts.CreateSession(ctx, "released", "task-released", "agent-a", "", "pod-c", "uid-c", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	releaseRow(t, ts, "released")
	if err := ts.CreateSession(ctx, "terminated", "task-terminated", "agent-a", "", "pod-d", "uid-d", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := ts.TerminateSession(ctx, "terminated"); err != nil {
		t.Fatalf("TerminateSession: %v", err)
	}
	// A second session sharing pod-a's exact (pod, uid), so the DISTINCT
	// itself is exercised, not just the state/owner_pod filter.
	if err := ts.CreateSession(ctx, "owned-running-2", "task-owned-running-2", "agent-a", "", "pod-a", "uid-a", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	// A third session sharing pod-a's name but a *different* uid, so the
	// pairing (not just the pod name) is exercised.
	if err := ts.CreateSession(ctx, "owned-running-3", "task-owned-running-3", "agent-a", "", "pod-a", "uid-a2", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	got, err := ts.ListDistinctActiveOwners(ctx)
	if err != nil {
		t.Fatalf("ListDistinctActiveOwners: %v", err)
	}
	gotSet := make(map[ownerIncarnation]bool, len(got))
	for _, o := range got {
		gotSet[o] = true
	}
	want := map[ownerIncarnation]bool{
		{pod: "pod-a", uid: "uid-a"}:  true,
		{pod: "pod-a", uid: "uid-a2"}: true,
		{pod: "pod-b", uid: "uid-b"}:  true,
	}
	if len(gotSet) != len(want) {
		t.Errorf("ListDistinctActiveOwners = %v, want exactly %v", got, want)
	}
	for o := range want {
		if !gotSet[o] {
			t.Errorf("ListDistinctActiveOwners missing expected owner %+v", o)
		}
	}
	for o := range gotSet {
		if !want[o] {
			t.Errorf("ListDistinctActiveOwners unexpectedly returned %+v (should be excluded: released or terminated)", o)
		}
	}
}

// TestSessionStore_ListSessionsOwnedByPodUID_ScopesToExactUID confirms
// sessions currently owned by the same pod name but a *different* uid are
// excluded -- this is what lets the salvage sweep re-select a specific dead
// incarnation's own sessions without also picking up a same-named
// replacement's already-legitimate claim.
func TestSessionStore_ListSessionsOwnedByPodUID_ScopesToExactUID(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")

	if err := ts.CreateSession(ctx, "old-incarnation", "task-old-incarnation", "agent-a", "", "pod-a", "old-uid", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := ts.CreateSession(ctx, "new-incarnation", "task-new-incarnation", "agent-a", "", "pod-a", "new-uid", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	sessions, next, err := ts.ListSessionsOwnedByPodUID(ctx, "", "pod-a", "old-uid")
	if err != nil {
		t.Fatalf("ListSessionsOwnedByPodUID: %v", err)
	}
	if next != "" {
		t.Errorf("ListSessionsOwnedByPodUID nextPageToken = %q, want empty", next)
	}
	if len(sessions) != 1 || sessions[0].id != "old-incarnation" {
		t.Errorf("ListSessionsOwnedByPodUID(pod-a, old-uid) = %v, want exactly [old-incarnation]", sessions)
	}
}

// newTestSessionStore returns a sqlSessionStore backed by a fresh, temp-file
// SQLite database sharing its connection with a real eventlog.EventLog,
// the same way production wiring does.
func newTestSessionStore(t *testing.T) (*sqlSessionStore, eventlog.EventLog) {
	t.Helper()
	el, err := eventlog.OpenSQLiteEventLog(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("OpenSQLiteEventLog: %v", err)
	}
	t.Cleanup(func() { el.Close() })
	db, dialect, ok := eventlog.SQLDB(el)
	if !ok {
		t.Fatalf("eventlog.SQLDB: not a SQL-backed EventLog")
	}
	ts, err := newSQLSessionStore(context.Background(), db, dialect)
	if err != nil {
		t.Fatalf("newSQLSessionStore: %v", err)
	}
	return ts, el
}

// TestSessionStore_RequestCancel confirms a cancellation request is recorded only on the task, and requesting it again changes nothing.
func TestSessionStore_RequestCancel(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()

	bootstrap := relaytest.EnvNew(a2a.MessageRoleUser, relay.CheckpointdIdentity, "agent-a", "seed")
	if err := ts.CreateSession(ctx, "session-1", "task-1", "agent-a", "", "pod-1", "uid-1", bootstrap); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	for range 2 {
		if err := ts.RequestCancel(ctx, "task-1", "session-1"); err != nil {
			t.Fatalf("RequestCancel: %v", err)
		}
		if task, err := ts.SessionTask(ctx, "task-1"); err != nil || !task.cancelRequested || task.ended {
			t.Errorf("SessionTask = %+v, %v, want a request on a task that has not ended", task, err)
		}
	}
	row, err := ts.GetSession(ctx, "session-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	// The session outlives its canceled task, and a relay loop of the session serves the request.
	if row.state != sessionStateRunning {
		t.Errorf("session state = %q, want %q", row.state, sessionStateRunning)
	}
}

// TestSessionStore_ListReleasedTerminations confirms only a TERMINATING session nobody owns is listed, since an owner finishes its own teardown.
func TestSessionStore_ListReleasedTerminations(t *testing.T) {
	ctx := context.Background()
	_, _, store := newTestServerController(t, nil)
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
	for _, id := range []string{"released", "owned", "running"} {
		if err := store.CreateSession(ctx, id, string(a2a.NewTaskID()), "a", "", "pod-0", "uid-0", newBootstrap("a", msg)); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"released", "owned"} {
		if _, err := store.MarkTerminating(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	releaseRow(t, store, "released")
	releaseRow(t, store, "running")
	if ids, err := store.ListReleasedTerminations(ctx); err != nil || !slices.Equal(ids, []string{"released"}) {
		t.Fatalf("ListReleasedTerminations = %v, %v, want only the TERMINATING session nobody owns", ids, err)
	}
}

// TestSessionStore_ClaimExpiredSessionThenDelete confirms only a TERMINATED session nobody owns, unchanged since the cutoff and with every end published, is claimed, and only its owner deletes it with its tasks and history.
func TestSessionStore_ClaimExpiredSessionThenDelete(t *testing.T) {
	ts, _ := newTestSessionStore(t)
	ctx := context.Background()
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("one"))
	create := func(id string) {
		t.Helper()
		if err := ts.CreateSession(ctx, id, "task-"+id, "a", "", "pod-0", "uid-0", newBootstrap("a", msg)); err != nil {
			t.Fatal(err)
		}
	}
	age := func(id string) {
		t.Helper()
		if _, err := ts.db.Exec("UPDATE checkpointd_sessions SET last_updated = 1 WHERE id = $1", id); err != nil {
			t.Fatal(err)
		}
	}
	cutoff := time.Now()
	for _, id := range []string{"expired", "running", "owned", "unpublished"} {
		create(id)
		if id != "running" {
			if err := ts.TerminateSession(ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		if id != "owned" {
			releaseRow(t, ts, id)
		}
		age(id)
	}
	if _, err := ts.db.Exec("UPDATE checkpointd_session_tasks SET ended = 1, end_published = 0 WHERE session_id = $1", "unpublished"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"running", "owned", "unpublished"} {
		if claimed, err := ts.ClaimExpiredSession(ctx, id, "pod-1", "uid-1", cutoff); err != nil || claimed {
			t.Errorf("ClaimExpiredSession(%s) = %v, %v, want not claimed", id, claimed, err)
		}
	}
	if claimed, err := ts.ClaimExpiredSession(ctx, "expired", "pod-1", "uid-1", cutoff); err != nil || !claimed {
		t.Fatalf("ClaimExpiredSession(expired) = %v, %v, want claimed", claimed, err)
	}
	if deleted, err := ts.DeleteOwnedSession(ctx, "expired", "pod-2", "uid-2"); err != nil || deleted {
		t.Fatalf("DeleteOwnedSession by another owner = %v, %v, want not deleted", deleted, err)
	}
	if deleted, err := ts.DeleteOwnedSession(ctx, "expired", "pod-1", "uid-1"); err != nil || !deleted {
		t.Fatalf("DeleteOwnedSession by its owner = %v, %v, want deleted", deleted, err)
	}
	if _, err := ts.GetSession(ctx, "expired"); !errors.Is(err, sql.ErrNoRows) {
		t.Errorf("GetSession after delete = %v, want ErrNoRows", err)
	}
	if _, err := ts.SessionTask(ctx, "task-expired"); err == nil {
		t.Error("the deleted session's task row is still there")
	}
}

// TestWithTableEnds confirms the session tables end a task the log doesn't: a refused first message ends it rejected, and a session's end cancels every unfinished task the store holds or a cancellation was requested for.
func TestWithTableEnds(t *testing.T) {
	const taskID a2a.TaskID = "task-1"
	running := &sessionRow{id: "ctx-1", taskID: string(taskID), state: sessionStateRunning}
	ending := &sessionRow{id: "ctx-1", taskID: string(taskID), state: sessionStateTerminating}
	accepted := &sessionRow{id: "ctx-1", taskID: string(taskID), state: sessionStateTerminating, admission: admissionAccepted}
	for _, tc := range []struct {
		name      string
		task      sessionTask
		sess      *sessionRow
		phase     relay.Phase
		state     a2a.TaskState
		wantPhase relay.Phase
		wantState a2a.TaskState
	}{
		{"the store refused the first message", sessionTask{rejected: true}, running, relay.PhaseUnsent, a2a.TaskStateSubmitted, relay.PhaseTask, a2a.TaskStateRejected},
		{"a running session's pending task", sessionTask{}, running, relay.PhasePending, a2a.TaskStateSubmitted, relay.PhasePending, a2a.TaskStateSubmitted},
		{"the store never answered the first message", sessionTask{}, ending, relay.PhaseUnsent, a2a.TaskStateSubmitted, relay.PhaseUnsent, a2a.TaskStateSubmitted},
		{"the store accepted the first message, which no agent got", sessionTask{}, accepted, relay.PhaseUnsent, a2a.TaskStateSubmitted, relay.PhaseTask, a2a.TaskStateCanceled},
		{"the first agent never answered", sessionTask{}, ending, relay.PhasePending, a2a.TaskStateSubmitted, relay.PhaseTask, a2a.TaskStateCanceled},
		{"the first agent answered with a message", sessionTask{}, ending, relay.PhaseMessage, a2a.TaskStateSubmitted, relay.PhaseMessage, a2a.TaskStateSubmitted},
		{"a cancellation was requested", sessionTask{cancelRequested: true}, ending, relay.PhaseMessage, a2a.TaskStateSubmitted, relay.PhaseTask, a2a.TaskStateCanceled},
		{"the task waits for input", sessionTask{}, ending, relay.PhaseTask, a2a.TaskStateInputRequired, relay.PhaseTask, a2a.TaskStateCanceled},
		{"the task completed", sessionTask{}, ending, relay.PhaseTask, a2a.TaskStateCompleted, relay.PhaseTask, a2a.TaskStateCompleted},
	} {
		status := relay.Status{Update: &a2a.TaskStatusUpdateEvent{TaskID: taskID, Status: a2a.TaskStatus{State: tc.state}}, Phase: tc.phase}
		got := withTableEnds(status, tc.task, tc.sess, taskID)
		if got.Phase != tc.wantPhase || got.State() != tc.wantState {
			t.Errorf("%s: phase %v, state %s, want phase %v, state %s", tc.name, got.Phase, got.State(), tc.wantPhase, tc.wantState)
		}
		if status.State() != tc.state {
			t.Errorf("%s: the log's status changed to %s, want it left as derived", tc.name, status.State())
		}
	}
}
