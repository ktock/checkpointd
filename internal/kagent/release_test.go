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
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ktock/checkpointd/internal/controller/eventlog"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// newTestReleases returns Releases on a fresh SQLite database.
func newTestReleases(t *testing.T) *Releases {
	t.Helper()
	el, err := eventlog.OpenSQLiteEventLog(filepath.Join(t.TempDir(), "release.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { el.Close() })
	db, _, _ := eventlog.SQLDB(el)
	r, err := NewReleases(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// template returns the ObjectRef of ActorTemplate demo/name.
func template(name string) *ateapipb.ObjectRef {
	return &ateapipb.ObjectRef{Atespace: "demo", Name: name}
}

// TestRelease_OnlyWithoutUses confirms a release is refused while an actor uses the ActorTemplate, is accepted once its actor is forgotten, and then makes Use refuse the ActorTemplate.
func TestRelease_OnlyWithoutUses(t *testing.T) {
	ctx := context.Background()
	r := newTestReleases(t)
	if err := r.Use(ctx, "actor-1", template("agent-old")); err != nil {
		t.Fatal(err)
	}
	if err := r.Use(ctx, "actor-2", template("agent-new")); err != nil {
		t.Fatal(err)
	}
	if accepted, err := r.Release(ctx, "rev-old", "demo", "agent-old", "uid-1"); err != nil || accepted {
		t.Fatalf("Release while an actor uses it = %v, %v, want refused", accepted, err)
	}
	if err := r.Use(ctx, "actor-3", template("agent-old")); err != nil {
		t.Errorf("Use after a refused release = %v, want the ActorTemplate still usable", err)
	}

	if err := r.Forget(ctx, "actor-1"); err != nil {
		t.Fatal(err)
	}
	if err := r.Forget(ctx, "actor-3"); err != nil {
		t.Fatal(err)
	}
	if accepted, err := r.Release(ctx, "rev-old", "demo", "agent-old", "uid-1"); err != nil || !accepted {
		t.Fatalf("Release once no actor uses it = %v, %v, want accepted", accepted, err)
	}
	if err := r.Use(ctx, "actor-4", template("agent-old")); !errors.Is(err, errReleased) {
		t.Errorf("Use after an accepted release = %v, want the ActorTemplate refused", err)
	}
	if err := r.Use(ctx, "actor-5", template("agent-new")); err != nil {
		t.Errorf("Use of another ActorTemplate = %v, want it usable", err)
	}
}

// TestRelease_NeverWithANewUse runs a release's two steps and a new use's two steps in every order that keeps each side's own, and confirms they never both go ahead.
// The steps are the real ones Release and Use run, a write and then a read of the other side's write.
func TestRelease_NeverWithANewUse(t *testing.T) {
	// order lists which side runs each step: r for the release, u for the use.
	for _, order := range []string{"rruu", "ruru", "ruur", "urru", "urur", "uurr"} {
		ctx := context.Background()
		r := newTestReleases(t)
		var releaseStep, useStep int
		var used, released bool
		for _, side := range order {
			var err error
			switch {
			case side == 'r' && releaseStep == 0:
				err = r.recordRelease(ctx, "rev-old", "demo", "agent-old", "uid-1")
				releaseStep++
			case side == 'r':
				used, err = r.inUse(ctx, "demo", "agent-old")
			case useStep == 0:
				err = r.recordUse(ctx, "actor-1", template("agent-old"))
				useStep++
			default:
				released, err = r.released(ctx, template("agent-old"))
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		// The release goes ahead when it saw no use, and the use goes ahead when it saw no release.
		if !used && !released {
			t.Errorf("order %s: the release saw no use and the use saw no release, so both went ahead", order)
		}
	}
}

// TestRelease_Reconcile confirms a release lifts only once kagent holds its revision unmarked again, which means it was rebuilt, and that any other release stays.
func TestRelease_Reconcile(t *testing.T) {
	ctx := context.Background()
	r := newTestReleases(t)
	for _, name := range []string{"rebuilt", "deleting", "deleted", "unanswered"} {
		if accepted, err := r.Release(ctx, "rev-"+name, "demo", name, "uid"); err != nil || !accepted {
			t.Fatalf("Release(%s) = %v, %v", name, accepted, err)
		}
	}
	released := func(name string) bool {
		got, err := r.released(ctx, template(name))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	// kagent answers as it would for each revision: rebuilt and unmarked, still marked, gone, or unreachable.
	rebuilt := func(_ context.Context, revision string) (bool, error) {
		switch revision {
		case "rev-rebuilt":
			return true, nil
		case "rev-unanswered":
			return false, errors.New("kagent unreachable")
		}
		return false, nil
	}
	if err := r.Reconcile(ctx, rebuilt); err == nil {
		t.Error("Reconcile hid that kagent couldn't answer for one revision")
	}
	if released("rebuilt") {
		t.Error("a rebuilt revision's ActorTemplate stayed released")
	}
	for _, name := range []string{"deleting", "deleted", "unanswered"} {
		if !released(name) {
			t.Errorf("the release of %s was lifted without proof of a rebuild", name)
		}
	}

	// A later release of the same name for another revision survives an answer about the earlier one.
	if accepted, err := r.Release(ctx, "rev-newer", "demo", "deleting", "uid-2"); err != nil || !accepted {
		t.Fatalf("Release = %v, %v", accepted, err)
	}
	if err := r.unreleaseRevision(ctx, "demo", "deleting", "rev-deleting"); err != nil {
		t.Fatal(err)
	}
	if !released("deleting") {
		t.Error("lifting an earlier revision's release lifted the newer one")
	}
}

// TestRelease_ServeHTTP confirms kagent gets 200 for an ActorTemplate no actor uses, 409 for one in use, and 400 for a body that names none.
func TestRelease_ServeHTTP(t *testing.T) {
	r := newTestReleases(t)
	if err := r.Use(context.Background(), "actor-1", template("in-use")); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(ReleasePath, r)
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"actorTemplateAtespace":"demo","actorTemplateName":"unused","actorTemplateUid":"u"}`, http.StatusOK},
		{`{"actorTemplateAtespace":"demo","actorTemplateName":"in-use","actorTemplateUid":"u"}`, http.StatusConflict},
		{`{}`, http.StatusBadRequest},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/revisions/rev-1/release", strings.NewReader(tc.body)))
		if rec.Code != tc.want {
			t.Errorf("POST %s = %d, want %d", tc.body, rec.Code, tc.want)
		}
	}
}

// TestRelease_StaleMissingActorKeepsItsTemplate confirms a start that read an existing actor as missing adds the harness's ActorTemplate without dropping the actor's own, so a release of either is refused until the actor is forgotten.
func TestRelease_StaleMissingActorKeepsItsTemplate(t *testing.T) {
	ctx := context.Background()
	r := newTestReleases(t)
	if err := r.Use(ctx, "conv-1", template("agent-old")); err != nil {
		t.Fatal(err)
	}
	// A stale NotFound makes the next start record the harness's newer ActorTemplate.
	if err := r.Use(ctx, "conv-1", template("agent-new")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"agent-old", "agent-new"} {
		if accepted, err := r.Release(ctx, "rev-"+name, "demo", name, "uid"); err != nil || accepted {
			t.Errorf("Release(%s) = %v, %v, want it refused while the actor may run on it", name, accepted, err)
		}
	}
	if actors, err := r.ActorsOn(ctx, template("agent-old")); err != nil || !slices.Equal(actors, []string{"conv-1"}) {
		t.Errorf("ActorsOn = %v, %v, want the actor once", actors, err)
	}
	if err := r.Forget(ctx, "conv-1"); err != nil {
		t.Fatal(err)
	}
	if accepted, err := r.Release(ctx, "rev-agent-old", "demo", "agent-old", "uid"); err != nil || !accepted {
		t.Errorf("Release after Forget = %v, %v, want it accepted", accepted, err)
	}
}
