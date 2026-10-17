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
	"path/filepath"
	"testing"

	"github.com/ktock/checkpointd/internal/controller/eventlog"
)

// newTestIncarnations returns an incarnation registry over a fresh SQLite database.
func newTestIncarnations(t *testing.T) *SQLIncarnations {
	t.Helper()
	el, err := eventlog.OpenSQLiteEventLog(filepath.Join(t.TempDir(), "incarnations.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { el.Close() })
	db, _, _ := eventlog.SQLDB(el)
	incarnations, err := NewSQLIncarnations(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	return incarnations
}

// TestSQLIncarnations_Issue confirms a drawn token issued before is drawn again, every token has one owner, and forgetting an actor frees only its tokens.
func TestSQLIncarnations_Issue(t *testing.T) {
	ctx := context.Background()
	incarnations := newTestIncarnations(t)
	draws := []string{"token-a", "token-a", "token-a", "token-b"}
	incarnations.newToken = func() string {
		next := draws[0]
		draws = draws[1:]
		return next
	}
	first, err := incarnations.Issue(ctx, "conv-1")
	if err != nil || first != "token-a" {
		t.Fatalf("Issue = %q, %v, want token-a", first, err)
	}
	// The next two draws collide with token-a, so Issue draws until token-b.
	second, err := incarnations.Issue(ctx, "conv-2")
	if err != nil || second != "token-b" {
		t.Fatalf("Issue after collisions = %q, %v, want token-b", second, err)
	}
	for token, want := range map[string]string{"token-a": "conv-1", "token-b": "conv-2", "token-c": ""} {
		if owner, err := incarnations.Owner(ctx, token); err != nil || owner != want {
			t.Errorf("Owner(%s) = %q, %v, want %q", token, owner, err, want)
		}
	}
	if err := incarnations.Forget(ctx, "conv-1"); err != nil {
		t.Fatal(err)
	}
	if owner, _ := incarnations.Owner(ctx, "token-a"); owner != "" {
		t.Errorf("Owner(token-a) after Forget = %q, want none", owner)
	}
	if owner, _ := incarnations.Owner(ctx, "token-b"); owner != "conv-2" {
		t.Errorf("Owner(token-b) after forgetting another actor = %q, want conv-2", owner)
	}

	// A registry that only ever draws issued tokens gives up instead of looping.
	incarnations.newToken = func() string { return "token-b" }
	if _, err := incarnations.Issue(ctx, "conv-3"); err == nil {
		t.Error("Issue with every draw taken = nil error, want one")
	}
}
