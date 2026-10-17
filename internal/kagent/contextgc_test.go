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
	"slices"
	"testing"
)

// fakeRelay serves contexts and records the contexts it ends.
type fakeRelay struct {
	contexts map[string]string
	// busy holds the contexts another replica drives, which EndContext cannot end.
	busy  map[string]bool
	ended []string
}

func (r *fakeRelay) Contexts(context.Context) (map[string]string, error) {
	return r.contexts, nil
}

func (r *fakeRelay) EndContext(_ context.Context, contextID, _ string) (bool, error) {
	if r.busy[contextID] {
		return false, nil
	}
	r.ended = append(r.ended, contextID)
	delete(r.contexts, contextID)
	return true, nil
}

// fakeSessions reports the kagent Sessions in exists as existing.
type fakeSessions struct {
	exists map[string]bool
}

func (f *fakeSessions) SessionExists(_ context.Context, _, sessionID string) (bool, error) {
	return f.exists[sessionID], nil
}

// TestContextGC confirms a collection ends only the contexts whose kagent Session is gone, and retries one another replica still drives.
func TestContextGC(t *testing.T) {
	relay := &fakeRelay{
		contexts: map[string]string{"kept": "ns/agent", "gone": "ns/agent", "busy": "ns/agent"},
		busy:     map[string]bool{"busy": true},
	}
	g := NewContextGC(relay, &fakeSessions{exists: map[string]bool{"kept": true}})
	ctx := context.Background()

	g.collect(ctx)
	if !slices.Equal(relay.ended, []string{"gone"}) {
		t.Errorf("ended contexts = %v, want only the deleted Session's", relay.ended)
	}

	delete(relay.busy, "busy")
	g.collect(ctx)
	if !slices.Equal(relay.ended, []string{"gone", "busy"}) {
		t.Errorf("ended contexts after the other replica stopped = %v, want busy ended too", relay.ended)
	}
}
