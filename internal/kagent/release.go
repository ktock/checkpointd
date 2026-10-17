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

package kagent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// ReleasePath is the route kagent's GC asks a delegated runtime on before it deletes a revision's ActorTemplate.
const ReleasePath = "POST /revisions/{revision}/release"

// errReleased is the start guard's refusal of an ActorTemplate kagent was told it may delete.
var errReleased = errors.New("ActorTemplate released for deletion")

// Releases answers kagent's question whether a revision's ActorTemplate may be deleted, and keeps checkpointd from ever using one it allowed.
// It records which ActorTemplate each actor runs on in checkpointd's own database, so no decision depends on a read of Substrate.
type Releases struct {
	db *sql.DB
}

// NewReleases creates the tables of releases and of the ActorTemplates actors use in db when they don't exist.
func NewReleases(ctx context.Context, db *sql.DB) (*Releases, error) {
	for _, schema := range []string{`CREATE TABLE IF NOT EXISTS checkpointd_released_templates (
		atespace TEXT NOT NULL,
		name TEXT NOT NULL,
		uid TEXT NOT NULL,
		revision TEXT NOT NULL,
		PRIMARY KEY (atespace, name)
	)`, `CREATE TABLE IF NOT EXISTS checkpointd_actor_templates (
		actor_id TEXT NOT NULL,
		atespace TEXT NOT NULL,
		name TEXT NOT NULL,
		PRIMARY KEY (actor_id, atespace, name)
	)`} {
		if _, err := db.ExecContext(ctx, schema); err != nil {
			return nil, fmt.Errorf("creating the ActorTemplate release tables: %w", err)
		}
	}
	return &Releases{db: db}, nil
}

// Release reports whether kagent may delete ActorTemplate atespace/name of revision, which it may only when no actor uses it.
// It commits the released row before it reads the uses, and Use commits the use before it reads the releases, so a release and a new use can never both go ahead.
// kagent asks only once it marked the revision for deletion, which keeps the revision from being referenced, so an answer stays true until the deletion.
func (r *Releases) Release(ctx context.Context, revision, atespace, name, uid string) (bool, error) {
	if err := r.recordRelease(ctx, revision, atespace, name, uid); err != nil {
		return false, err
	}
	used, err := r.inUse(ctx, atespace, name)
	if err != nil {
		return false, r.unrelease(ctx, atespace, name, err)
	}
	if used {
		return false, r.unrelease(ctx, atespace, name, nil)
	}
	return true, nil
}

// recordRelease commits the release of ActorTemplate atespace/name of revision, which is a release's write.
func (r *Releases) recordRelease(ctx context.Context, revision, atespace, name, uid string) error {
	// A repeated release names the revision kagent asks about now, since an ActorTemplate's name stands for one revision.
	if _, err := r.db.ExecContext(ctx, `INSERT INTO checkpointd_released_templates (atespace, name, uid, revision) VALUES ($1, $2, $3, $4)
		ON CONFLICT (atespace, name) DO UPDATE SET uid = excluded.uid, revision = excluded.revision`,
		atespace, name, uid, revision); err != nil {
		return fmt.Errorf("recording the release of ActorTemplate %s/%s: %w", atespace, name, err)
	}
	return nil
}

// inUse reports whether an actor uses ActorTemplate atespace/name, which is a release's read.
func (r *Releases) inUse(ctx context.Context, atespace, name string) (bool, error) {
	var used int
	err := r.db.QueryRowContext(ctx, "SELECT 1 FROM checkpointd_actor_templates WHERE atespace = $1 AND name = $2 LIMIT 1", atespace, name).Scan(&used)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("reading the uses of ActorTemplate %s/%s: %w", atespace, name, err)
	}
	return true, nil
}

// unrelease removes the released row of ActorTemplate atespace/name, and returns cause, or the removal's own error.
func (r *Releases) unrelease(ctx context.Context, atespace, name string, cause error) error {
	if _, err := r.db.ExecContext(ctx, "DELETE FROM checkpointd_released_templates WHERE atespace = $1 AND name = $2", atespace, name); err != nil {
		return fmt.Errorf("removing the release of ActorTemplate %s/%s: %w", atespace, name, err)
	}
	return cause
}

// Use records that actorID runs on template, and then refuses template when kagent was told it may delete it, which the substrate harness asks before it creates or resumes the actor.
func (r *Releases) Use(ctx context.Context, actorID string, template *ateapipb.ObjectRef) error {
	if err := r.recordUse(ctx, actorID, template); err != nil {
		return err
	}
	released, err := r.released(ctx, template)
	if err != nil {
		return err
	}
	if released {
		return errReleased
	}
	return nil
}

// recordUse commits that actorID runs on template, which is a use's write.
func (r *Releases) recordUse(ctx context.Context, actorID string, template *ateapipb.ObjectRef) error {
	// A use is only ever added, since a stale read of a missing actor may name an ActorTemplate other than the one the actor runs on.
	if _, err := r.db.ExecContext(ctx, `INSERT INTO checkpointd_actor_templates (actor_id, atespace, name) VALUES ($1, $2, $3)
		ON CONFLICT (actor_id, atespace, name) DO NOTHING`,
		actorID, template.GetAtespace(), template.GetName()); err != nil {
		return fmt.Errorf("recording that actor %s uses ActorTemplate %s/%s: %w", actorID, template.GetAtespace(), template.GetName(), err)
	}
	return nil
}

// released reports whether template was released for deletion, which is a use's read.
func (r *Releases) released(ctx context.Context, template *ateapipb.ObjectRef) (bool, error) {
	var released int
	err := r.db.QueryRowContext(ctx, "SELECT 1 FROM checkpointd_released_templates WHERE atespace = $1 AND name = $2", template.GetAtespace(), template.GetName()).Scan(&released)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("reading the release of ActorTemplate %s/%s: %w", template.GetAtespace(), template.GetName(), err)
	}
	return true, nil
}

// Forget removes the record of actorID's ActorTemplate once its actor is deleted.
func (r *Releases) Forget(ctx context.Context, actorID string) error {
	if _, err := r.db.ExecContext(ctx, "DELETE FROM checkpointd_actor_templates WHERE actor_id = $1", actorID); err != nil {
		return fmt.Errorf("forgetting the ActorTemplates of actor %s: %w", actorID, err)
	}
	return nil
}

// ActorsOn returns the actors recorded as running on template, which includes one about to be created on it.
func (r *Releases) ActorsOn(ctx context.Context, template *ateapipb.ObjectRef) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT DISTINCT actor_id FROM checkpointd_actor_templates WHERE atespace = $1 AND name = $2 ORDER BY actor_id", template.GetAtespace(), template.GetName())
	if err != nil {
		return nil, fmt.Errorf("listing actors on ActorTemplate %s/%s: %w", template.GetAtespace(), template.GetName(), err)
	}
	defer rows.Close()
	var actors []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		actors = append(actors, id)
	}
	return actors, rows.Err()
}

// Reconcile lifts each release whose revision rebuilt reports existing and unmarked again, and keeps every other one.
// kagent deletes a revision's row only after its ActorTemplate, and marks a revision before it asks, so an unmarked revision under a released name is a rebuild with a new ActorTemplate.
// The rows are read before kagent is asked, so a release recorded later is never lifted by an answer from before its mark.
func (r *Releases) Reconcile(ctx context.Context, rebuilt func(ctx context.Context, revision string) (bool, error)) error {
	rows, err := r.db.QueryContext(ctx, "SELECT atespace, name, revision FROM checkpointd_released_templates")
	if err != nil {
		return fmt.Errorf("listing released ActorTemplates: %w", err)
	}
	type release struct{ atespace, name, revision string }
	var releases []release
	for rows.Next() {
		var rel release
		if err := rows.Scan(&rel.atespace, &rel.name, &rel.revision); err != nil {
			rows.Close()
			return fmt.Errorf("reading released ActorTemplates: %w", err)
		}
		releases = append(releases, rel)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("reading released ActorTemplates: %w", err)
	}
	var errs []error
	for _, rel := range releases {
		lift, err := rebuilt(ctx, rel.revision)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if lift {
			errs = append(errs, r.unreleaseRevision(ctx, rel.atespace, rel.name, rel.revision))
		}
	}
	return errors.Join(errs...)
}

// unreleaseRevision removes the release of ActorTemplate atespace/name while it still names revision, so a release kagent asked for since stays.
func (r *Releases) unreleaseRevision(ctx context.Context, atespace, name, revision string) error {
	if _, err := r.db.ExecContext(ctx, "DELETE FROM checkpointd_released_templates WHERE atespace = $1 AND name = $2 AND revision = $3", atespace, name, revision); err != nil {
		return fmt.Errorf("lifting the release of ActorTemplate %s/%s: %w", atespace, name, err)
	}
	return nil
}

// releaseRequest is the body of kagent's question about a revision's ActorTemplate.
type releaseRequest struct {
	ActorTemplateAtespace string `json:"actorTemplateAtespace"`
	ActorTemplateName     string `json:"actorTemplateName"`
	ActorTemplateUID      string `json:"actorTemplateUid"`
}

// ServeHTTP answers kagent's question at ReleasePath: 200 lets kagent delete the ActorTemplate, and 409 keeps it.
func (r *Releases) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	var body releaseRequest
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.ActorTemplateAtespace == "" || body.ActorTemplateName == "" {
		http.Error(w, "the body must name the ActorTemplate's atespace and name", http.StatusBadRequest)
		return
	}
	accepted, err := r.Release(req.Context(), req.PathValue("revision"), body.ActorTemplateAtespace, body.ActorTemplateName, body.ActorTemplateUID)
	if err != nil {
		slog.WarnContext(req.Context(), "release: answering kagent failed, so it keeps the ActorTemplate", "revision", req.PathValue("revision"), "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !accepted {
		slog.InfoContext(req.Context(), "release: an actor still uses the ActorTemplate, so kagent keeps it", "revision", req.PathValue("revision"), "template", body.ActorTemplateAtespace+"/"+body.ActorTemplateName)
		http.Error(w, "an actor still uses the ActorTemplate", http.StatusConflict)
		return
	}
	slog.InfoContext(req.Context(), "release: kagent may delete the ActorTemplate", "revision", req.PathValue("revision"), "template", body.ActorTemplateAtespace+"/"+body.ActorTemplateName)
	w.WriteHeader(http.StatusOK)
}
