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

package utils

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ktock/checkpointd/internal/controller"
)

// TestRetryBackoff_NotFoundUsesSlowCurve confirms an unresolvable-agent
// error (wrapped the same way Controller.Exec actually wraps it:
// controller.ErrHarnessNotFound through two levels of fmt.Errorf's %w) gets
// the Kubernetes-style slow curve: 10s, 20s, 40s, ..., capped at 5m -- and
// stays capped, never growing past it. Pure, no real sleeping.
func TestRetryBackoff_NotFoundUsesSlowCurve(t *testing.T) {
	err := fmt.Errorf("failed to get harness %q: %w", "missing", fmt.Errorf("agent %q not found: %w", "missing", controller.ErrHarnessNotFound))
	want := []time.Duration{
		10 * time.Second,
		20 * time.Second,
		40 * time.Second,
		80 * time.Second,
		160 * time.Second,
		5 * time.Minute, // 320s would exceed the cap
		5 * time.Minute, // stays capped
	}
	var b Backoff
	for i, w := range want {
		if got := b.Next(err); got != w {
			t.Errorf("attempt %d: delay = %s, want %s", i+1, got, w)
		}
	}
}

// TestRetryBackoff_ConnFailUsesFastCurve confirms any other error gets the
// standard fast curve: 1s, 2s, 4s, ..., capped at 30s. Pure, no real
// sleeping.
func TestRetryBackoff_ConnFailUsesFastCurve(t *testing.T) {
	err := errors.New("connection refused")
	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second, // 32s would exceed the cap
		30 * time.Second, // stays capped
	}
	var b Backoff
	for i, w := range want {
		if got := b.Next(err); got != w {
			t.Errorf("attempt %d: delay = %s, want %s", i+1, got, w)
		}
	}
}

// TestRetryBackoff_ClassesAreIndependent confirms the two curves track
// separately: a run of connFail failures doesn't advance the notFound
// curve, and switching to notFound doesn't inherit or reset connFail's own
// progress -- covering the case where a hop legitimately alternates between
// the two (e.g. under --discover, the target agent briefly disappears from
// the ActorTemplate list, then reappears but its actor is slow to start).
func TestRetryBackoff_ClassesAreIndependent(t *testing.T) {
	notFoundErr := fmt.Errorf("not found: %w", controller.ErrHarnessNotFound)
	connFailErr := errors.New("connection refused")

	var b Backoff
	if got, want := b.Next(connFailErr), 1*time.Second; got != want {
		t.Fatalf("connFail attempt 1: delay = %s, want %s", got, want)
	}
	if got, want := b.Next(connFailErr), 2*time.Second; got != want {
		t.Fatalf("connFail attempt 2: delay = %s, want %s", got, want)
	}
	// Switching to notFound starts at its own initial delay, unaffected by
	// connFail's progress so far.
	if got, want := b.Next(notFoundErr), 10*time.Second; got != want {
		t.Fatalf("notFound attempt 1 (after 2 connFail attempts): delay = %s, want %s", got, want)
	}
	// Switching back to connFail resumes exactly where it left off (3rd
	// attempt: 4s), not reset by the intervening notFound call.
	if got, want := b.Next(connFailErr), 4*time.Second; got != want {
		t.Fatalf("connFail attempt 3 (after 1 notFound attempt): delay = %s, want %s", got, want)
	}
}
