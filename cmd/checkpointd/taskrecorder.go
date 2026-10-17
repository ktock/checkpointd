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
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/internal/controller/eventlog"
)

// sqlTaskRecorder keeps whole tasks in checkpointd_tasks as a2a-go's own store does, and serves GetTask and ListTasks from them.
type sqlTaskRecorder struct {
	db *sql.DB
}

// newSQLTaskRecorder creates checkpointd_tasks (if it doesn't exist yet) on db
// and returns a recorder backed by it. dialect must be "sqlite" or "postgres".
func newSQLTaskRecorder(db *sql.DB, dialect string) (*sqlTaskRecorder, error) {
	var intType string
	if dialect == "postgres" {
		intType = "BIGINT"
	} else if dialect == "sqlite" {
		intType = "INTEGER"
	} else {
		return nil, fmt.Errorf("taskstore: unknown dialect %q", dialect)
	}
	create := func(exec interface {
		Exec(query string, args ...any) (sql.Result, error)
	}) error {
		if _, err := exec.Exec(fmt.Sprintf(`
			CREATE TABLE IF NOT EXISTS checkpointd_tasks (
				task_id TEXT NOT NULL,
				context_id TEXT NOT NULL,
				owner_agent TEXT NOT NULL,
				session_id TEXT NOT NULL,
				status TEXT NOT NULL,
				task TEXT NOT NULL,
				last_updated %s NOT NULL,
				version %s NOT NULL,
				PRIMARY KEY (task_id, owner_agent, session_id)
			)`, intType, intType)); err != nil {
			return fmt.Errorf("taskstore: create checkpointd_tasks table: %w", err)
		}
		return nil
	}
	// Postgres needs the CREATE TABLE serialized across replicas (see eventlog.WithPostgresSchemaLock).
	if dialect == "postgres" {
		if err := eventlog.WithPostgresSchemaLock(context.Background(), db, func(tx *sql.Tx) error { return create(tx) }); err != nil {
			return nil, err
		}
	} else if err := create(db); err != nil {
		return nil, err
	}
	return &sqlTaskRecorder{db: db}, nil
}

func (r *sqlTaskRecorder) RecordCall(context.Context, *a2a.Message) {}

// Accept starts the task with input as an a2a-go agent does, or adds input to the task's history as a2a-go's server does with a task's next message and marks the task working again.
// The built-in store refuses no message, so it reports false only with an error.
func (r *sqlTaskRecorder) Accept(ctx context.Context, sessionID, agent string, input *a2a.Message, taskID, assignedTaskID string) (bool, error) {
	if input == nil {
		return true, nil
	}
	id := a2a.TaskID(assignedTaskID)
	if taskID != "" {
		id = a2a.TaskID(taskID)
	}
	err := r.update(ctx, sessionID, agent, id, func(stored *a2a.Task) (*a2a.Task, error) {
		if stored == nil {
			return newTask(sessionID, id, input), nil
		}
		if stored.Status.State.Terminal() {
			return nil, nil
		}
		next := addInput(stored, input)
		if taskID == "" {
			return next, nil
		}
		// A follow-up runs the task again, so it is working once accepted, as kagent's store and an a2a-go agent's first event make it.
		return applyStatus(next, &a2a.TaskStatusUpdateEvent{TaskID: id, ContextID: stored.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}, nil)
	})
	return err == nil, err
}

// Withdraw deletes the task Accept started, since a2a-go keeps no task for an agent that answered with a message.
func (r *sqlTaskRecorder) Withdraw(ctx context.Context, sessionID, agent string, _ *a2a.Message, assignedTaskID string) error {
	if _, err := r.db.ExecContext(ctx, "DELETE FROM checkpointd_tasks WHERE task_id = $1 AND owner_agent = $2 AND session_id = $3", assignedTaskID, agent, sessionID); err != nil {
		return fmt.Errorf("taskstore: withdraw task %s: %w", assignedTaskID, err)
	}
	return nil
}

// Publish applies update and artifacts to the stored task as a2a-go's server applies a status update.
func (r *sqlTaskRecorder) Publish(ctx context.Context, sessionID, agent string, input *a2a.Message, update *a2a.TaskStatusUpdateEvent, artifacts []*a2a.Artifact) error {
	return r.update(ctx, sessionID, agent, update.TaskID, func(stored *a2a.Task) (*a2a.Task, error) {
		if stored == nil {
			stored = newTask(sessionID, update.TaskID, input)
		}
		return applyStatus(addInput(stored, input), update, artifacts)
	})
}

// Task returns agent's task taskID of session sessionID with its whole history.
func (r *sqlTaskRecorder) Task(ctx context.Context, sessionID, agent string, taskID a2a.TaskID) (*a2a.Task, error) {
	var b string
	err := r.db.QueryRowContext(ctx, "SELECT task FROM checkpointd_tasks WHERE task_id = $1 AND owner_agent = $2 AND session_id = $3", string(taskID), agent, sessionID).Scan(&b)
	if err == sql.ErrNoRows {
		return nil, a2a.ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("taskstore: get task %s: %w", taskID, err)
	}
	return decodeTask(b)
}

// Get returns agent's task taskID with its history trimmed as a2a-go's GetTask does.
func (r *sqlTaskRecorder) Get(ctx context.Context, taskID a2a.TaskID, agent string, historyLength *int) (*a2a.Task, error) {
	row, err := r.getRow(ctx, taskID, agent)
	if err != nil {
		return nil, err
	}
	return trimHistory(row.task, historyLength), nil
}

func (r *sqlTaskRecorder) DeleteSession(ctx context.Context, sessionID string) error {
	if _, err := r.db.ExecContext(ctx, "DELETE FROM checkpointd_tasks WHERE session_id = $1", sessionID); err != nil {
		return fmt.Errorf("taskstore: delete the tasks of session %s: %w", sessionID, err)
	}
	return nil
}

// update replaces agent's task taskID of session sessionID with what change returns for the stored task, or nil when there is none.
// A nil result leaves the store as it is.
func (r *sqlTaskRecorder) update(ctx context.Context, sessionID, agent string, taskID a2a.TaskID, change func(*a2a.Task) (*a2a.Task, error)) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("taskstore: begin tx: %w", err)
	}
	defer tx.Rollback()
	var stored *a2a.Task
	var b string
	switch err := tx.QueryRowContext(ctx, "SELECT task FROM checkpointd_tasks WHERE task_id = $1 AND owner_agent = $2 AND session_id = $3", string(taskID), agent, sessionID).Scan(&b); {
	case err == sql.ErrNoRows:
	case err != nil:
		return fmt.Errorf("taskstore: read task %s: %w", taskID, err)
	default:
		if stored, err = decodeTask(b); err != nil {
			return err
		}
	}
	next, err := change(stored)
	if err != nil || next == nil {
		return err
	}
	encoded, err := json.Marshal(next)
	if err != nil {
		return fmt.Errorf("taskstore: encode task %s: %w", taskID, err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO checkpointd_tasks (task_id, context_id, owner_agent, session_id, status, task, last_updated, version) VALUES ($1, $2, $3, $4, $5, $6, $7, 1)
		ON CONFLICT (task_id, owner_agent, session_id) DO UPDATE SET status = excluded.status, task = excluded.task, last_updated = excluded.last_updated, version = checkpointd_tasks.version + 1`,
		string(taskID), next.ContextID, agent, sessionID, string(next.Status.State), string(encoded), time.Now().UnixNano()); err != nil {
		return fmt.Errorf("taskstore: write task %s: %w", taskID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("taskstore: commit task %s: %w", taskID, err)
	}
	return nil
}

// decodeTask decodes a task checkpointd_tasks holds.
func decodeTask(b string) (*a2a.Task, error) {
	var task a2a.Task
	if err := json.Unmarshal([]byte(b), &task); err != nil {
		return nil, fmt.Errorf("taskstore: decode task: %w", err)
	}
	return &task, nil
}

// rowScanner is the shared shape of *sql.Row and *sql.Rows' own Scan.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanTaskRow(s rowScanner) (*taskRow, error) {
	var r taskRow
	var b string
	if err := s.Scan(&r.taskID, &r.contextID, &r.ownerAgent, &r.sessionID, &r.status, &b, &r.lastUpdated); err != nil {
		if err == sql.ErrNoRows {
			return nil, a2a.ErrTaskNotFound
		}
		return nil, fmt.Errorf("taskstore: get: %w", err)
	}
	task, err := decodeTask(b)
	if err != nil {
		return nil, err
	}
	r.task = task
	return &r, nil
}

// getRow resolves taskID's row, scoped to ownerAgent.
func (r *sqlTaskRecorder) getRow(ctx context.Context, taskID a2a.TaskID, ownerAgent string) (*taskRow, error) {
	row := r.db.QueryRowContext(ctx,
		"SELECT task_id, context_id, owner_agent, session_id, status, task, last_updated FROM checkpointd_tasks WHERE task_id = $1 AND owner_agent = $2",
		string(taskID), ownerAgent)
	return scanTaskRow(row)
}

// List lists agent's tasks, newest first.
func (r *sqlTaskRecorder) List(ctx context.Context, ownerAgent string, req *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	pageSize := req.PageSize
	switch {
	case pageSize == 0:
		pageSize = 50
	case pageSize < 1 || pageSize > 100:
		return nil, fmt.Errorf("page size must be between 1 and 100 inclusive, got %d: %w", pageSize, a2a.ErrInvalidRequest)
	}

	where := "WHERE 1=1"
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if ownerAgent != "" {
		where += " AND owner_agent = " + arg(ownerAgent)
	}
	if req.ContextID != "" {
		where += " AND context_id = " + arg(req.ContextID)
	}
	if req.Status != a2a.TaskStateUnspecified {
		where += " AND status = " + arg(string(req.Status))
	}

	var totalSize int
	countQuery := "SELECT COUNT(*) FROM checkpointd_tasks " + where
	if err := r.db.QueryRowContext(ctx, countQuery, args...).Scan(&totalSize); err != nil {
		return nil, fmt.Errorf("taskstore: list count: %w", err)
	}

	var cursorUpdated int64
	var cursorTaskID string
	if req.PageToken != "" {
		var err error
		cursorUpdated, cursorTaskID, err = decodeListTasksPageToken(req.PageToken)
		if err != nil {
			return nil, err
		}
		where += fmt.Sprintf(" AND (last_updated < %s OR (last_updated = %s AND task_id < %s))",
			arg(cursorUpdated), arg(cursorUpdated), arg(cursorTaskID))
	}

	query := "SELECT task_id, context_id, owner_agent, session_id, status, task, last_updated FROM checkpointd_tasks " +
		where + fmt.Sprintf(" ORDER BY last_updated DESC, task_id DESC LIMIT %s", arg(pageSize+1))
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("taskstore: list: %w", err)
	}
	defer rows.Close()

	var taskRows []*taskRow
	for rows.Next() {
		row, err := scanTaskRow(rows)
		if err != nil {
			return nil, fmt.Errorf("taskstore: list scan: %w", err)
		}
		taskRows = append(taskRows, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("taskstore: list iterate: %w", err)
	}

	var nextPageToken string
	if len(taskRows) > pageSize {
		last := taskRows[pageSize-1]
		nextPageToken = encodeListTasksPageToken(last.lastUpdated, last.taskID)
		taskRows = taskRows[:pageSize]
	}

	// a2a-go's store lists defaultListHistoryLength messages of history unless the request names a length.
	historyLength := req.HistoryLength
	if historyLength == nil {
		n := defaultListHistoryLength
		historyLength = &n
	}
	tasks := make([]*a2a.Task, 0, len(taskRows))
	for _, row := range taskRows {
		task := trimHistory(row.task, historyLength)
		if !req.IncludeArtifacts {
			task.Artifacts = nil
		}
		tasks = append(tasks, task)
	}

	return &a2a.ListTasksResponse{
		Tasks:         tasks,
		TotalSize:     totalSize,
		PageSize:      pageSize,
		NextPageToken: nextPageToken,
	}, nil
}

// taskRow is one checkpointd_tasks row.
type taskRow struct {
	taskID      string
	contextID   string
	ownerAgent  string
	sessionID   string
	status      string
	task        *a2a.Task
	lastUpdated int64
}

// defaultListHistoryLength is how many messages of each task's history ListTasks embeds by default, as in a2a-go's own store.
const defaultListHistoryLength = 100

// encodeListTasksPageToken/decodeListTasksPageToken are checkpointd's own
// opaque keyset-pagination cursor -- (last_updated, task_id), matching the
// column pair ListTasks already sorts and filters by -- not required to be
// compatible with any other server's own page tokens, only checkpointd's own
// across calls.
func encodeListTasksPageToken(lastUpdated int64, taskID string) string {
	return base64.URLEncoding.EncodeToString(fmt.Appendf(nil, "%d_%s", lastUpdated, taskID))
}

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
