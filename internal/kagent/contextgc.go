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
	"log/slog"
	"time"
)

// A kagent Session is one A2A context, and checkpointd runs all of a context's tasks in one session that lives until kagent deletes the Session.

// Relay is what the ContextGC needs from checkpointd's relay.
type Relay interface {
	// Contexts returns each A2A context that has a live session, mapped to the session's first agent.
	Contexts(ctx context.Context) (map[string]string, error)
	// EndContext cancels the running task of agent's session for contextID and tears the session down.
	// It reports false until the session terminated, which its owner or the termination loop finishes.
	EndContext(ctx context.Context, contextID, agent string) (ended bool, err error)
}

// Sessions reports whether kagent still has a Session, which RemoteTaskStore implements.
type Sessions interface {
	SessionExists(ctx context.Context, agent, sessionID string) (bool, error)
}

// ContextGC ends the session of every context whose kagent Session is gone, since kagent does not tell checkpointd about deletions.
type ContextGC struct {
	relay    Relay
	sessions Sessions
}

// NewContextGC creates a ContextGC that ends contexts through relay, and asks sessions whether a kagent Session still exists.
func NewContextGC(relay Relay, sessions Sessions) *ContextGC {
	return &ContextGC{relay: relay, sessions: sessions}
}

// Run collects every interval until ctx ends.
func (g *ContextGC) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.collect(ctx)
		}
	}
}

// collect ends the session of every context whose kagent Session no longer exists.
func (g *ContextGC) collect(ctx context.Context) {
	contexts, err := g.relay.Contexts(ctx)
	if err != nil {
		slog.Info("context GC: listing contexts failed", "error", err)
		return
	}
	for contextID, agent := range contexts {
		exists, err := g.sessions.SessionExists(ctx, agent, contextID)
		if err != nil {
			slog.Info("context GC: checking a kagent Session failed", "context", contextID, "error", err)
			continue
		}
		if exists {
			continue
		}
		ended, err := g.relay.EndContext(ctx, contextID, agent)
		if err != nil {
			slog.Info("context GC: ending a context whose kagent Session is gone failed", "context", contextID, "error", err)
			continue
		}
		if !ended {
			// The session's owner or the termination loop finishes the teardown, and a later collection confirms it.
			slog.Info("context GC: the session of a context whose kagent Session is gone is still being torn down", "context", contextID)
			continue
		}
		slog.Info("context GC: ended a context whose kagent Session is gone", "context", contextID)
	}
}
