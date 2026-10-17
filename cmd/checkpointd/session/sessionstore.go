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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/ktock/checkpointd/cmd/checkpointd/relay"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
	"github.com/ktock/checkpointd/internal/hop"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// sqlSessionStore holds checkpointd's session tables, which its durability protocol runs on together with the event log.
type sqlSessionStore struct {
	db *sql.DB
}

// newSQLSessionStore creates the session tables (if they don't exist yet) on db
// and returns a store backed by them. dialect must be "sqlite" or "postgres".
func newSQLSessionStore(ctx context.Context, db *sql.DB, dialect string) (*sqlSessionStore, error) {
	if dialect != "postgres" && dialect != "sqlite" {
		return nil, fmt.Errorf("sessionstore: unknown dialect %q", dialect)
	}
	create := func(exec sqlExecer) error { return createSessionsTable(exec, dialect) }
	// Postgres needs the CREATE TABLEs serialized across replicas (see eventlog.WithPostgresSchemaLock).
	if dialect == "postgres" {
		if err := eventlog.WithPostgresSchemaLock(ctx, db, func(tx *sql.Tx) error { return create(tx) }); err != nil {
			return nil, err
		}
	} else if err := create(db); err != nil {
		return nil, err
	}
	return &sqlSessionStore{db: db}, nil
}

// Session states.
const (
	// RUNNING covers a session's entire life from the moment a
	// client's SendMessage bootstraps a brand-new relay loop until
	// the moment it's decided to be done.
	sessionStateRunning = "RUNNING"

	// Nothing further will ever be relayed for this session. Must
	// itself be durable before any of the teardown work starts, so
	// a crash mid-teardown resumes straight into finishing that teardown
	sessionStateTerminating = "TERMINATING"

	// Nothing ever transitions a session back to RUNNING or TERMINATING.
	sessionStateTerminated = "TERMINATED"
)

// sqlExecer is satisfied by both *sql.DB and *sql.Tx, so schema creation can
// run either directly or inside eventlog.WithPostgresSchemaLock's transaction.
type sqlExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

// createSessionsTable creates checkpointd_sessions (if it doesn't exist yet) on
// exec. checkpointd_sessions is the durable anchor of one A2A context's relay
// loop, whose ID is the context ID.
func createSessionsTable(exec sqlExecer, dialect string) error {
	intType := "BIGINT"
	if dialect == "sqlite" {
		intType = "INTEGER"
	}
	// message holds the current task's newest client message, which is its first message until a follow-up is recorded.
	// admission holds the task store's answer to that message, and follow_up reports that the message is a follow-up rather than the task's first.
	if _, err := exec.Exec(fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS checkpointd_sessions (
			id TEXT PRIMARY KEY,
			task_id TEXT NOT NULL UNIQUE,
			state TEXT NOT NULL,
			owner_agent TEXT NOT NULL,
			owner_pod TEXT NOT NULL DEFAULT '',
			owner_uid TEXT NOT NULL DEFAULT '',
			message TEXT NOT NULL,
			admission TEXT NOT NULL DEFAULT '',
			follow_up INTEGER NOT NULL DEFAULT 0,
			last_updated %s NOT NULL,
			published_step %s NOT NULL DEFAULT 0,
			owner_harness TEXT NOT NULL DEFAULT ''
		)`, intType, intType)); err != nil {
		return fmt.Errorf("sessionstore: create checkpointd_sessions table: %w", err)
	}
	// checkpointd_session_tasks maps each task checkpointd assigned to its session, since a session's row names only its current task.
	// cancel_requested records that CancelTask asked to cancel the task, which only a relay loop of the session serves.
	// ended records that the task ended, as the session's event log or the store's refusal of its first message records it, so SQL can find requests whose task still runs.
	// end_published records that the task store took that end, which only decides whether the end is published again.
	// rejected records that the task store refused the task's first message, so the task ended rejected without a turn.
	// end_state records the state the task ended with, which is empty for a first agent that answered with a plain message, since such a task holds no status.
	if _, err := exec.Exec(`
		CREATE TABLE IF NOT EXISTS checkpointd_session_tasks (
			task_id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL,
			cancel_requested INTEGER NOT NULL DEFAULT 0,
			ended INTEGER NOT NULL DEFAULT 0,
			end_published INTEGER NOT NULL DEFAULT 0,
			rejected INTEGER NOT NULL DEFAULT 0,
			end_state TEXT NOT NULL DEFAULT ''
		)`); err != nil {
		return fmt.Errorf("sessionstore: create checkpointd_session_tasks table: %w", err)
	}
	return nil
}

// sessionRow is one checkpointd_sessions row, read back via GetSession.
type sessionRow struct {
	id         string
	taskID     string
	state      string
	ownerAgent string
	ownerPod   string
	ownerUID   string
	// message is the current task's newest client message, which is its first message until a follow-up is recorded.
	message *hop.Envelope
	// admission is the task store's answer to message: empty, admissionAccepted or admissionRefused.
	admission string
	// followUp reports that message is a follow-up to a task its first agent replied with, rather than the task's first message.
	followUp    bool
	lastUpdated int64
	// publishedStep is the session's last event step the task store is up to date with.
	publishedStep int64
	// ownerHarness is the harness that runs ownerAgent's actor, or empty for ownerAgent's own.
	ownerHarness string
}

// relaySession returns the static part of r that the relay runs the session with.
func (r *sessionRow) relaySession() relay.Session {
	return relay.Session{ID: r.id, TaskID: r.taskID, Agent: r.ownerAgent, Harness: r.ownerHarness, Message: r.message}
}

// ending reports whether r's session is TERMINATING or TERMINATED, which cancels every task that has not ended.
func (r *sessionRow) ending() bool {
	return r.state == sessionStateTerminating || r.state == sessionStateTerminated
}

// The task store's answers to a session's message.
const (
	admissionAccepted = "accepted"
	admissionRefused  = "refused"
)

// errDuplicateSessionID wraps CreateSession's own error when its session id or task id already exists.
var errDuplicateSessionID = errors.New("sessionstore: session id already exists")

// CreateSession durably creates id's session row in RUNNING state, owned
// from inception by (ownerPod, ownerUID) (a brand-new session id has no
// cross-instance contention, so no separate claim step is needed), together
// with message, the task's first message, and taskID, the A2A task ID it reserves for the session's task.
// It returns errDuplicateSessionID if id's session already exists.
func (s *sqlSessionStore) CreateSession(ctx context.Context, id, taskID, ownerAgent, ownerHarness, ownerPod, ownerUID string, message *hop.Envelope) error {
	b, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("sessionstore: encoding message: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sessionstore: create session: begin tx: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO checkpointd_sessions (id, task_id, state, owner_agent, owner_harness, owner_pod, owner_uid, message, last_updated) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
		id, taskID, sessionStateRunning, ownerAgent, ownerHarness, ownerPod, ownerUID, string(b), time.Now().UnixNano()); err != nil {
		if isDuplicateKeyError(err) {
			return fmt.Errorf("%w: %w", errDuplicateSessionID, err)
		}
		return fmt.Errorf("sessionstore: create session: %w", err)
	}
	if err := insertSessionTask(ctx, tx, taskID, id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sessionstore: create session: commit: %w", err)
	}
	return nil
}

// insertSessionTask maps task taskID to session sessionID.
func insertSessionTask(ctx context.Context, tx *sql.Tx, taskID, sessionID string) error {
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO checkpointd_session_tasks (task_id, session_id) VALUES ($1, $2)", taskID, sessionID); err != nil {
		if isDuplicateKeyError(err) {
			return fmt.Errorf("%w: %w", errDuplicateSessionID, err)
		}
		return fmt.Errorf("sessionstore: map task %s to session %s: %w", taskID, sessionID, err)
	}
	return nil
}

// sessionTask is one checkpointd_session_tasks row.
type sessionTask struct {
	sessionID string
	// cancelRequested means CancelTask asked to cancel the task.
	cancelRequested bool
	// ended means the task ended, as the session's event log or the store's refusal of its first message records it.
	ended bool
	// rejected means the task store refused the task's first message.
	rejected bool
	// endState is the state the task ended with once ended is set, which is empty for a task whose first agent answered with a plain message.
	endState a2a.TaskState
	// endPublished means the task store took the task's end.
	endPublished bool
}

// withTableEnds returns status, task taskID's status as its session's log records it, with the ends that only the session tables record, given t, the task's row, and sess, its session's row.
// The store's refusal of the task's first message ends the task rejected, since no turn of it ever ran.
// A session's end cancels every task that has not ended and that the store holds or a cancellation was requested for, which carries no message of the agent.
// A task whose first agent answered with a plain message holds no status, so it stays withdrawn.
func withTableEnds(status relay.Status, t sessionTask, sess *sessionRow, taskID a2a.TaskID) relay.Status {
	end := func(state a2a.TaskState) relay.Status {
		update := *status.Update
		update.Status = a2a.TaskStatus{State: state}
		status.Update, status.Phase = &update, relay.PhaseTask
		return status
	}
	if t.rejected {
		status.Artifacts, status.AgentHasTask = nil, false
		return end(a2a.TaskStateRejected)
	}
	if status.State().Terminal() {
		return status
	}
	if t.ended && t.endState != "" {
		// An end only the table records, such as the failure of a task whose actor is lost, stands whether or not the session ends.
		return end(t.endState)
	}
	if !sess.ending() {
		return status
	}
	// The store holds a task once its first message was delivered, or once it accepted that message, and only the current task's message is in the row.
	accepted := sess.taskID == string(taskID) && sess.admission == admissionAccepted
	switch {
	case t.cancelRequested, status.Phase == relay.PhaseTask, status.Phase == relay.PhasePending, status.Phase == relay.PhaseUnsent && accepted:
		return end(a2a.TaskStateCanceled)
	}
	return status
}

// SessionTask returns the row of task taskID, or a2a.ErrTaskNotFound.
func (s *sqlSessionStore) SessionTask(ctx context.Context, taskID a2a.TaskID) (sessionTask, error) {
	var t sessionTask
	if err := s.db.QueryRowContext(ctx,
		"SELECT session_id, cancel_requested, ended, end_published, rejected, end_state FROM checkpointd_session_tasks WHERE task_id = $1", string(taskID)).Scan(&t.sessionID, &t.cancelRequested, &t.ended, &t.endPublished, &t.rejected, &t.endState); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return t, a2a.ErrTaskNotFound
		}
		return t, fmt.Errorf("sessionstore: session of task %s: %w", taskID, err)
	}
	return t, nil
}

// RequestCancel durably records that CancelTask asked to cancel task taskID of session sessionID.
// The request is the only record CancelTask writes, and a relay loop of the session serves it.
func (s *sqlSessionStore) RequestCancel(ctx context.Context, taskID a2a.TaskID, sessionID string) error {
	if _, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_session_tasks SET cancel_requested = 1 WHERE task_id = $1 AND session_id = $2", string(taskID), sessionID); err != nil {
		return fmt.Errorf("sessionstore: request the cancellation of task %s: %w", taskID, err)
	}
	return nil
}

// RecordMessage durably makes message, a follow-up, the current task's newest client message of session id, which the task store has not answered yet.
// Only the session's holder calls it, under its claim.
func (s *sqlSessionStore) RecordMessage(ctx context.Context, id string, message *hop.Envelope) error {
	b, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("sessionstore: encoding message: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, "UPDATE checkpointd_sessions SET message = $1, admission = '', follow_up = 1 WHERE id = $2", string(b), id); err != nil {
		return fmt.Errorf("sessionstore: record the message of session %s: %w", id, err)
	}
	return nil
}

// EndLost ends task taskID failed and marks session id TERMINATING in one transaction, since an actor the task needs is gone for good.
// Only the session's holder calls it, under its claim, and a crash before it lets the next attempt find the lost actor again.
func (s *sqlSessionStore) EndLost(ctx context.Context, id string, taskID a2a.TaskID) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sessionstore: end session %s for its lost actor: begin tx: %w", id, err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE checkpointd_session_tasks SET ended = 1, end_state = $1 WHERE task_id = $2 AND ended = 0", string(a2a.TaskStateFailed), string(taskID)); err != nil {
		return fmt.Errorf("sessionstore: fail task %s for its lost actor: %w", taskID, err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE checkpointd_sessions SET state = $1, last_updated = $2 WHERE id = $3 AND state = $4", sessionStateTerminating, time.Now().UnixNano(), id, sessionStateRunning); err != nil {
		return fmt.Errorf("sessionstore: mark session %s terminating for its lost actor: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sessionstore: end session %s for its lost actor: commit: %w", id, err)
	}
	return nil
}

// Admit durably records admission, the task store's answer to session id's message, and in the same transaction that task rejectedTask ended rejected unless that is empty.
// Only the session's holder calls it, under its claim.
func (s *sqlSessionStore) Admit(ctx context.Context, id, admission string, rejectedTask a2a.TaskID) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sessionstore: admit the message of session %s: begin tx: %w", id, err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE checkpointd_sessions SET admission = $1 WHERE id = $2", admission, id); err != nil {
		return fmt.Errorf("sessionstore: admit the message of session %s: %w", id, err)
	}
	if rejectedTask != "" {
		// The task ended without an event of its own, so ended lets the sync loop find its unpublished end.
		if _, err := tx.ExecContext(ctx, "UPDATE checkpointd_session_tasks SET rejected = 1, ended = 1, end_state = $1 WHERE task_id = $2", string(a2a.TaskStateRejected), string(rejectedTask)); err != nil {
			return fmt.Errorf("sessionstore: reject task %s: %w", rejectedTask, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sessionstore: admit the message of session %s: commit: %w", id, err)
	}
	return nil
}

// MarkEnded records that the session's event log ended task taskID with state, before anything publishes that end, and state is empty for a task whose first agent answered with a plain message.
func (s *sqlSessionStore) MarkEnded(ctx context.Context, taskID a2a.TaskID, state a2a.TaskState) error {
	if _, err := s.db.ExecContext(ctx, "UPDATE checkpointd_session_tasks SET ended = 1, end_state = $1 WHERE task_id = $2", string(state), string(taskID)); err != nil {
		return fmt.Errorf("sessionstore: mark task %s ended: %w", taskID, err)
	}
	return nil
}

// MarkSynced records in one transaction that the task store is up to date with session sessionID's events through step, and that it took the end of task ended unless that is empty.
func (s *sqlSessionStore) MarkSynced(ctx context.Context, sessionID string, step int64, ended a2a.TaskID) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sessionstore: mark session %s synced: begin tx: %w", sessionID, err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE checkpointd_sessions SET published_step = $1 WHERE id = $2", step, sessionID); err != nil {
		return fmt.Errorf("sessionstore: mark session %s synced: %w", sessionID, err)
	}
	if ended != "" {
		if _, err := tx.ExecContext(ctx, "UPDATE checkpointd_session_tasks SET end_published = 1 WHERE task_id = $1", string(ended)); err != nil {
			return fmt.Errorf("sessionstore: mark the end of task %s published: %w", ended, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sessionstore: mark session %s synced: commit: %w", sessionID, err)
	}
	return nil
}

// ListSessions returns each session that has not terminated, mapped to its first agent.
func (s *sqlSessionStore) ListSessions(ctx context.Context) (map[string]string, error) {
	sessions := make(map[string]string)
	rows, err := s.db.QueryContext(ctx, "SELECT id, owner_agent FROM checkpointd_sessions WHERE state <> $1", sessionStateTerminated)
	if err != nil {
		return nil, fmt.Errorf("sessionstore: list sessions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, agent string
		if err := rows.Scan(&id, &agent); err != nil {
			return nil, fmt.Errorf("sessionstore: list sessions scan: %w", err)
		}
		sessions[id] = agent
	}
	return sessions, rows.Err()
}

// StartSessionTask makes taskID, whose first message is message, the current task of id's session, which the task store has not answered yet.
// Recording message with it lets a resumed session deliver a first message the crashed replica never delivered.
func (s *sqlSessionStore) StartSessionTask(ctx context.Context, id, taskID string, message *hop.Envelope) error {
	b, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("sessionstore: encoding message: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sessionstore: start session task: begin tx: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET task_id = $1, message = $2, admission = '', follow_up = 0, last_updated = $3 WHERE id = $4",
		taskID, string(b), time.Now().UnixNano(), id); err != nil {
		return fmt.Errorf("sessionstore: start session task: %w", err)
	}
	if err := insertSessionTask(ctx, tx, taskID, id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sessionstore: start session task: commit: %w", err)
	}
	return nil
}

// ClaimSession atomically claims id for (ownerPod, ownerUID), succeeding
// only if nobody currently owns it (owner_pod is empty). Every path that
// drives, cancels, or tears down an existing session claims it first, so
// at most one instance ever actively drives it at a time.
func (s *sqlSessionStore) ClaimSession(ctx context.Context, id, ownerPod, ownerUID string) (claimed bool, err error) {
	res, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET owner_pod = $1, owner_uid = $2, last_updated = $3 WHERE id = $4 AND owner_pod = ''",
		ownerPod, ownerUID, time.Now().UnixNano(), id)
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim session: rows affected: %w", err)
	}
	return n == 1, nil
}

// ListIdleSessions returns up to sessionListPageSize RUNNING sessions that nobody owns and that nothing changed since cutoff.
func (s *sqlSessionStore) ListIdleSessions(ctx context.Context, cutoff time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		fmt.Sprintf("SELECT id FROM checkpointd_sessions WHERE state = $1 AND owner_pod = '' AND last_updated < $2 ORDER BY last_updated, id LIMIT %d", sessionListPageSize),
		sessionStateRunning, cutoff.UnixNano())
	if err != nil {
		return nil, fmt.Errorf("sessionstore: list idle sessions: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("sessionstore: list idle sessions scan: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// ClaimIdleSession is ClaimSession for a RUNNING session that nothing changed since cutoff.
func (s *sqlSessionStore) ClaimIdleSession(ctx context.Context, id, ownerPod, ownerUID string, cutoff time.Time) (claimed bool, err error) {
	res, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET owner_pod = $1, owner_uid = $2, last_updated = $3 WHERE id = $4 AND owner_pod = '' AND state = $5 AND last_updated < $6",
		ownerPod, ownerUID, time.Now().UnixNano(), id, sessionStateRunning, cutoff.UnixNano())
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim idle session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim idle session: rows affected: %w", err)
	}
	return n == 1, nil
}

// ClaimOrphanedSession atomically reassigns id's ownership to
// (newOwnerPod, newOwnerUID), succeeding only if its currently recorded
// owner_uid still equals expectedOwnerUID. Two callers share this one CAS
// shape: the salvage sweep and resume's own restamp step.
// Whichever of two racing callers' UPDATE lands first wins; the other affects
// 0 rows and is a silent, correct no-op.
func (s *sqlSessionStore) ClaimOrphanedSession(ctx context.Context, id, newOwnerPod, newOwnerUID, expectedOwnerUID string) (claimed bool, err error) {
	res, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET owner_pod = $1, owner_uid = $2, last_updated = $3 WHERE id = $4 AND owner_uid = $5",
		newOwnerPod, newOwnerUID, time.Now().UnixNano(), id, expectedOwnerUID)
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim orphaned session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim orphaned session: rows affected: %w", err)
	}
	return n == 1, nil
}

// ReleaseSession releases id, which ownerPod and ownerUID own, and reports whether it did, and it never releases a session someone else owns.
// It doesn't check what the session has left to do, since a loop picks up every request on a session nobody owns: an open cancellation request, a TERMINATING mark, and a task store behind the log.
func (s *sqlSessionStore) ReleaseSession(ctx context.Context, id, ownerPod, ownerUID string) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET owner_pod = '', owner_uid = '', last_updated = $1 WHERE id = $2 AND owner_pod = $3 AND owner_uid = $4",
		time.Now().UnixNano(), id, ownerPod, ownerUID)
	if err != nil {
		return false, fmt.Errorf("sessionstore: release session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sessionstore: release session: rows affected: %w", err)
	}
	return n == 1, nil
}

// Ping reports whether the database is currently reachable.
func (s *sqlSessionStore) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

// isDuplicateKeyError reports whether err is a primary-key/unique
// constraint violation from either SQL backend checkpointd supports.
func isDuplicateKeyError(err error) bool {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() {
		case sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY, sqlite3.SQLITE_CONSTRAINT_UNIQUE:
			return true
		}
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505" // unique_violation
	}
	return false
}

// MarkTerminating durably marks id's session TERMINATING -- called the
// moment it's decided that nothing further will ever be relayed for this
// session, before any of the teardown work that decision implies actually
// starts.
// relay.DeriveStatus reads a task of the session that has not ended as canceled, since nothing runs it anymore.
// It reports whether this call marked the session, which a session that wasn't RUNNING anymore leaves as it is.
func (s *sqlSessionStore) MarkTerminating(ctx context.Context, id string) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET state = $1, last_updated = $2 WHERE id = $3 AND state = $4",
		sessionStateTerminating, time.Now().UnixNano(), id, sessionStateRunning)
	if err != nil {
		return false, fmt.Errorf("sessionstore: mark session terminating: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sessionstore: mark session terminating: rows affected: %w", err)
	}
	return n == 1, nil
}

// TerminateSession durably marks id's session TERMINATED, the final step of its teardown once every actor it created has been deleted.
func (s *sqlSessionStore) TerminateSession(ctx context.Context, id string) error {
	if _, err := s.db.ExecContext(ctx,
		"UPDATE checkpointd_sessions SET state = $1, last_updated = $2 WHERE id = $3",
		sessionStateTerminated, time.Now().UnixNano(), id); err != nil {
		return fmt.Errorf("sessionstore: terminate session: %w", err)
	}
	return nil
}

// GetSession reads back id's current session row, or sql.ErrNoRows if none
// exists.
func (s *sqlSessionStore) GetSession(ctx context.Context, id string) (*sessionRow, error) {
	row := s.db.QueryRowContext(ctx,
		"SELECT id, task_id, state, owner_agent, owner_harness, owner_pod, owner_uid, message, admission, follow_up, last_updated, published_step FROM checkpointd_sessions WHERE id = $1", id)
	var r sessionRow
	var b string
	if err := row.Scan(&r.id, &r.taskID, &r.state, &r.ownerAgent, &r.ownerHarness, &r.ownerPod, &r.ownerUID, &b, &r.admission, &r.followUp, &r.lastUpdated, &r.publishedStep); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(b), &r.message); err != nil {
		return nil, fmt.Errorf("sessionstore: decoding the message of session %s: %w", id, err)
	}
	return &r, nil
}

// sessionListPageSize bounds how many sessions ListResumableSessions
// returns per call.
const sessionListPageSize = 100

// resumableSession is one row ListResumableSessions returns.
type resumableSession struct {
	id       string
	state    string
	ownerUID string
}

// ListResumableSessions returns up to sessionListPageSize sessions not yet
// TERMINATED and currently owned by podName.
func (s *sqlSessionStore) ListResumableSessions(ctx context.Context, pageToken, podName string) (sessions []resumableSession, nextPageToken string, err error) {
	where := "WHERE state IN ($1, $2) AND owner_pod = $3"
	args := []any{sessionStateRunning, sessionStateTerminating, podName}
	if pageToken != "" {
		cursorUpdated, cursorID, err := decodeListTasksPageToken(pageToken)
		if err != nil {
			return nil, "", err
		}
		where += fmt.Sprintf(" AND (last_updated > $%d OR (last_updated = $%d AND id > $%d))",
			len(args)+1, len(args)+1, len(args)+2)
		args = append(args, cursorUpdated, cursorID)
	}
	query := "SELECT id, state, owner_uid, last_updated FROM checkpointd_sessions " + where +
		fmt.Sprintf(" ORDER BY last_updated, id LIMIT %d", sessionListPageSize+1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("sessionstore: list resumable sessions: %w", err)
	}
	defer rows.Close()

	type row struct {
		resumableSession
		lastUpdated int64
	}
	var all []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.state, &r.ownerUID, &r.lastUpdated); err != nil {
			return nil, "", fmt.Errorf("sessionstore: list resumable sessions scan: %w", err)
		}
		all = append(all, r)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("sessionstore: list resumable sessions iterate: %w", err)
	}

	if len(all) > sessionListPageSize {
		last := all[sessionListPageSize-1]
		nextPageToken = encodeListTasksPageToken(last.lastUpdated, last.id)
		all = all[:sessionListPageSize]
	}
	sessions = make([]resumableSession, len(all))
	for i, r := range all {
		sessions[i] = r.resumableSession
	}
	return sessions, nextPageToken, nil
}

// ownerIncarnation identifies one specific instance incarnation currently
// recorded as owning at least one active session.
type ownerIncarnation struct {
	pod string
	uid string
}

// ListDistinctActiveOwners returns every distinct (owner_pod, owner_uid)
// pair currently recorded among non-terminal, currently-owned sessions.
func (s *sqlSessionStore) ListDistinctActiveOwners(ctx context.Context) ([]ownerIncarnation, error) {
	rows, err := s.db.QueryContext(ctx,
		"SELECT DISTINCT owner_pod, owner_uid FROM checkpointd_sessions WHERE state IN ($1, $2) AND owner_pod != ''",
		sessionStateRunning, sessionStateTerminating)
	if err != nil {
		return nil, fmt.Errorf("sessionstore: list distinct active owners: %w", err)
	}
	defer rows.Close()

	var owners []ownerIncarnation
	for rows.Next() {
		var o ownerIncarnation
		if err := rows.Scan(&o.pod, &o.uid); err != nil {
			return nil, fmt.Errorf("sessionstore: list distinct active owners scan: %w", err)
		}
		owners = append(owners, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sessionstore: list distinct active owners iterate: %w", err)
	}
	return owners, nil
}

// ListUnpublishedSessions returns up to sessionListPageSize sessions nobody owns whose task store is behind their event log.
func (s *sqlSessionStore) ListUnpublishedSessions(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT id FROM checkpointd_sessions s WHERE owner_pod = '' AND (
			EXISTS (SELECT 1 FROM conversation_log l WHERE l.session_id = s.id AND l.session_step > s.published_step)
			OR EXISTS (SELECT 1 FROM checkpointd_session_tasks t WHERE t.session_id = s.id AND t.ended = 1 AND t.end_published = 0))
		ORDER BY last_updated, id LIMIT %d`, sessionListPageSize))
	if err != nil {
		return nil, fmt.Errorf("sessionstore: list unpublished sessions: %w", err)
	}
	defer rows.Close()
	var sessions []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("sessionstore: list unpublished sessions: %w", err)
		}
		sessions = append(sessions, id)
	}
	return sessions, rows.Err()
}

// ListReleasedTerminations returns up to sessionListPageSize sessions nobody owns that are marked TERMINATING, whose teardown nobody runs.
func (s *sqlSessionStore) ListReleasedTerminations(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT id FROM checkpointd_sessions WHERE owner_pod = '' AND state = $1
		ORDER BY last_updated, id LIMIT %d`, sessionListPageSize),
		sessionStateTerminating)
	if err != nil {
		return nil, fmt.Errorf("sessionstore: list released terminations: %w", err)
	}
	defer rows.Close()
	var sessions []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("sessionstore: list released terminations scan: %w", err)
		}
		sessions = append(sessions, id)
	}
	return sessions, rows.Err()
}

// ListReleasedCancellations returns up to sessionListPageSize RUNNING sessions nobody owns whose current task has a cancellation request to serve.
func (s *sqlSessionStore) ListReleasedCancellations(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT id FROM checkpointd_sessions s WHERE owner_pod = '' AND state = $1
			AND EXISTS (SELECT 1 FROM checkpointd_session_tasks t WHERE t.task_id = s.task_id AND t.cancel_requested = 1 AND t.ended = 0)
		ORDER BY last_updated, id LIMIT %d`, sessionListPageSize),
		sessionStateRunning)
	if err != nil {
		return nil, fmt.Errorf("sessionstore: list released cancellations: %w", err)
	}
	defer rows.Close()
	var sessions []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("sessionstore: list released cancellations scan: %w", err)
		}
		sessions = append(sessions, id)
	}
	return sessions, rows.Err()
}

// ListSessionsOwnedByPodUID returns up to sessionListPageSize sessions not
// yet TERMINATED and currently owned by exactly (podName, ownerUID) -- used
// by the salvage sweep once it has confirmed that specific incarnation is
// no longer alive, so that a same-named replacement's own, already-claimed
// sessions (now carrying a different uid) are never returned alongside it.
func (s *sqlSessionStore) ListSessionsOwnedByPodUID(ctx context.Context, pageToken, podName, ownerUID string) (sessions []resumableSession, nextPageToken string, err error) {
	where := "WHERE state IN ($1, $2) AND owner_pod = $3 AND owner_uid = $4"
	args := []any{sessionStateRunning, sessionStateTerminating, podName, ownerUID}
	if pageToken != "" {
		cursorUpdated, cursorID, err := decodeListTasksPageToken(pageToken)
		if err != nil {
			return nil, "", err
		}
		where += fmt.Sprintf(" AND (last_updated > $%d OR (last_updated = $%d AND id > $%d))",
			len(args)+1, len(args)+1, len(args)+2)
		args = append(args, cursorUpdated, cursorID)
	}
	query := "SELECT id, state, owner_uid, last_updated FROM checkpointd_sessions " + where +
		fmt.Sprintf(" ORDER BY last_updated, id LIMIT %d", sessionListPageSize+1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("sessionstore: list sessions owned by pod/uid: %w", err)
	}
	defer rows.Close()

	type row struct {
		resumableSession
		lastUpdated int64
	}
	var all []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.state, &r.ownerUID, &r.lastUpdated); err != nil {
			return nil, "", fmt.Errorf("sessionstore: list sessions owned by pod/uid scan: %w", err)
		}
		all = append(all, r)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("sessionstore: list sessions owned by pod/uid iterate: %w", err)
	}

	if len(all) > sessionListPageSize {
		last := all[sessionListPageSize-1]
		nextPageToken = encodeListTasksPageToken(last.lastUpdated, last.id)
		all = all[:sessionListPageSize]
	}
	sessions = make([]resumableSession, len(all))
	for i, r := range all {
		sessions[i] = r.resumableSession
	}
	return sessions, nextPageToken, nil
}

// ListExpiredSessions returns up to retentionBatchSize sessions that terminated before cutoff.
func (s *sqlSessionStore) ListExpiredSessions(ctx context.Context, cutoff time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		"SELECT id FROM checkpointd_sessions WHERE state = $1 AND last_updated < $2 ORDER BY last_updated LIMIT $3",
		sessionStateTerminated, cutoff.UnixNano(), retentionBatchSize)
	if err != nil {
		return nil, fmt.Errorf("retention: querying expired sessions: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("retention: scanning expired session: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("retention: iterating expired sessions: %w", err)
	}
	return ids, nil
}

// ClaimExpiredSession is ClaimSession for a TERMINATED session that nothing changed since cutoff and whose task store took every end.
// The log is what the task store sync publishes from, so a session whose ends the store hasn't taken stays.
func (s *sqlSessionStore) ClaimExpiredSession(ctx context.Context, id, ownerPod, ownerUID string, cutoff time.Time) (claimed bool, err error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE checkpointd_sessions SET owner_pod = $1, owner_uid = $2, last_updated = $3
		WHERE id = $4 AND owner_pod = '' AND state = $5 AND last_updated < $6
			AND NOT EXISTS (SELECT 1 FROM checkpointd_session_tasks t WHERE t.session_id = $4 AND t.ended = 1 AND t.end_published = 0)`,
		ownerPod, ownerUID, time.Now().UnixNano(), id, sessionStateTerminated, cutoff.UnixNano())
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim expired session: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sessionstore: claim expired session: rows affected: %w", err)
	}
	return n == 1, nil
}

// DeleteOwnedSession deletes session sessionID, its tasks and its history while ownerPod and ownerUID own it, and reports whether it did.
func (s *sqlSessionStore) DeleteOwnedSession(ctx context.Context, sessionID, ownerPod, ownerUID string) (deleted bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "DELETE FROM checkpointd_sessions WHERE id = $1 AND owner_pod = $2 AND owner_uid = $3", sessionID, ownerPod, ownerUID)
	if err != nil {
		return false, fmt.Errorf("deleting checkpointd_sessions row: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM checkpointd_session_tasks WHERE session_id = $1", sessionID); err != nil {
		return false, fmt.Errorf("deleting checkpointd_session_tasks rows: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM conversation_log WHERE session_id = $1", sessionID); err != nil {
		return false, fmt.Errorf("deleting conversation_log rows: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return true, nil
}

// retentionBatchSize bounds how many expired sessions DeleteExpired
// considers per call. A large backlog is drained over multiple
// runRetentionLoop ticks instead of one huge transaction.
const retentionBatchSize = 100

// encodeListTasksPageToken/decodeListTasksPageToken are checkpointd's own
// opaque keyset-pagination cursor -- (last_updated, task_id), matching the
// column pair ListTasks already sorts and filters by -- not required to be
// compatible with any other server's own page tokens, only checkpointd's own
// across calls.
func encodeListTasksPageToken(lastUpdated int64, taskID string) string {
	return base64.URLEncoding.EncodeToString(fmt.Appendf(nil, "%d_%s", lastUpdated, taskID))
}

// decodeListTasksPageToken reverses encodeListTasksPageToken.
func decodeListTasksPageToken(token string) (lastUpdated int64, taskID string, err error) {
	decoded, err := base64.URLEncoding.DecodeString(token)
	if err != nil {
		return 0, "", a2a.ErrParseError
	}
	if _, err := fmt.Sscanf(string(decoded), "%d_%s", &lastUpdated, &taskID); err != nil {
		return 0, "", a2a.ErrParseError
	}
	return lastUpdated, taskID, nil
}
