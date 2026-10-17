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
	"time"

	"github.com/ktock/checkpointd/cmd/checkpointd/session"
	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	"github.com/ktock/checkpointd/internal/kagent"
)

// sessionRetention decides when a session ends, since A2A never ends a context.
type sessionRetention interface {
	// Run ends every session whose context is over, checking every interval until ctx ends.
	Run(ctx context.Context, interval time.Duration)
}

// kagent ends a session once kagent deletes its Session.
var _ sessionRetention = (*kagent.ContextGC)(nil)

// idleRetention ends every session whose last task ended more than period ago, which is how standalone checkpointd ends sessions.
type idleRetention struct {
	sessions *session.SessionsManager
	tasks    session.Recorder
	period   time.Duration
}

// newIdleRetention creates an idleRetention that ends ss's sessions, whose task status tasks records.
func newIdleRetention(ss *session.SessionsManager, tasks session.Recorder, period time.Duration) *idleRetention {
	return &idleRetention{sessions: ss, tasks: tasks, period: period}
}

// Run ends idle sessions every interval until ctx ends.
func (r *idleRetention) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ended, err := r.collect(ctx, time.Now().Add(-r.period))
			if err != nil {
				utils.Infof("session retention: %v", err)
			}
			if ended > 0 {
				utils.Infof("session retention: ended %d idle session(s)", ended)
			}
		}
	}
}

// collect ends every session that idled since before cutoff, and returns how many it ended.
func (r *idleRetention) collect(ctx context.Context, cutoff time.Time) (int, error) {
	return r.sessions.EndIdle(ctx, r.tasks, cutoff)
}
