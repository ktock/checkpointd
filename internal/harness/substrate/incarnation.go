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

package substrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// Incarnations issues the tokens checkpointd stamps actor processes with, and remembers which actor each belongs to.
// A process keeps its token only in memory, so a resumed process holding the token of its last checkpoint proves its memory came back.
type Incarnations interface {
	// Issue registers a new token for actorID, which no process was ever stamped with before.
	Issue(ctx context.Context, actorID string) (string, error)
	// Owner returns the actor token was issued to, or "" when checkpointd never issued it.
	Owner(ctx context.Context, token string) (string, error)
	// Forget removes actorID's tokens once its actor is deleted.
	Forget(ctx context.Context, actorID string) error
}

// issueAttempts bounds how many tokens Issue draws, since a collision of random UUIDs is already unheard of.
const issueAttempts = 10

// SQLIncarnations keeps issued tokens in checkpointd's own database, whose primary key refuses a token issued before.
type SQLIncarnations struct {
	db *sql.DB
	// newToken draws a candidate token.
	newToken func() string
}

var _ Incarnations = (*SQLIncarnations)(nil)

// NewSQLIncarnations creates the table of issued tokens in db when it doesn't exist.
func NewSQLIncarnations(ctx context.Context, db *sql.DB) (*SQLIncarnations, error) {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS checkpointd_incarnations (
		token TEXT NOT NULL PRIMARY KEY,
		actor_id TEXT NOT NULL
	)`); err != nil {
		return nil, fmt.Errorf("creating the incarnation table: %w", err)
	}
	return &SQLIncarnations{db: db, newToken: uuid.NewString}, nil
}

func (s *SQLIncarnations) Issue(ctx context.Context, actorID string) (string, error) {
	for range issueAttempts {
		token := s.newToken()
		res, err := s.db.ExecContext(ctx, "INSERT INTO checkpointd_incarnations (token, actor_id) VALUES ($1, $2) ON CONFLICT (token) DO NOTHING", token, actorID)
		if err != nil {
			return "", fmt.Errorf("issuing an incarnation token for actor %s: %w", actorID, err)
		}
		// A token issued before is never reused, so a collision draws another.
		if n, err := res.RowsAffected(); err != nil {
			return "", fmt.Errorf("issuing an incarnation token for actor %s: %w", actorID, err)
		} else if n == 1 {
			return token, nil
		}
	}
	return "", fmt.Errorf("every incarnation token drawn for actor %s was issued before", actorID)
}

func (s *SQLIncarnations) Owner(ctx context.Context, token string) (string, error) {
	var actorID string
	err := s.db.QueryRowContext(ctx, "SELECT actor_id FROM checkpointd_incarnations WHERE token = $1", token).Scan(&actorID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("reading the owner of an incarnation token: %w", err)
	}
	return actorID, nil
}

func (s *SQLIncarnations) Forget(ctx context.Context, actorID string) error {
	if _, err := s.db.ExecContext(ctx, "DELETE FROM checkpointd_incarnations WHERE actor_id = $1", actorID); err != nil {
		return fmt.Errorf("forgetting the incarnation tokens of actor %s: %w", actorID, err)
	}
	return nil
}
