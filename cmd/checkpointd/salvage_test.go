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

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// TestClientsetPodExistenceChecker_PodExists confirms the real,
// client-go-backed checker's outcomes: a genuinely Running pod under the
// exact uid is (true, nil); a missing pod, a Failed-phase pod, and a pod
// that exists under a *different* uid (already replaced) are all (false,
// nil) -- equally safe to salvage without waiting on Kubernetes GC or on
// the old uid's Pod object ever disappearing.
func TestClientsetPodExistenceChecker_PodExists(t *testing.T) {
	alive := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "alive-pod", Namespace: "ns", UID: "live-uid"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	failed := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "failed-pod", Namespace: "ns", UID: "dead-uid"},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	cs := fake.NewClientset(alive, failed)
	checker := &clientsetPodExistenceChecker{cs: cs}
	ctx := context.Background()

	tests := []struct {
		name, podName, uid string
		want               bool
	}{
		{"alive, matching uid", "alive-pod", "live-uid", true},
		{"alive, but a different (stale) uid", "alive-pod", "old-uid", false},
		{"never existed", "no-such-pod", "any-uid", false},
		{"Failed, matching uid", "failed-pod", "dead-uid", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := checker.PodExists(ctx, "ns", tt.podName, tt.uid)
			if err != nil {
				t.Fatalf("PodExists: %v", err)
			}
			if got != tt.want {
				t.Errorf("PodExists(%q, %q) = %v, want %v", tt.podName, tt.uid, got, tt.want)
			}
		})
	}
}

func TestOwnNamespace(t *testing.T) {
	writeNamespaceFile := func(t *testing.T, content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "namespace")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("reads the pod's own namespace file", func(t *testing.T) {
		if got, err := ownNamespace("", writeNamespaceFile(t, "from-file\n")); err != nil || got != "from-file" {
			t.Fatalf("ownNamespace = %q, %v; want from-file", got, err)
		}
	})
	t.Run("the flag overrides the file", func(t *testing.T) {
		if got, err := ownNamespace("from-flag", writeNamespaceFile(t, "from-file\n")); err != nil || got != "from-flag" {
			t.Fatalf("ownNamespace = %q, %v; want from-flag", got, err)
		}
	})
	t.Run("an empty file is an error", func(t *testing.T) {
		if _, err := ownNamespace("", writeNamespaceFile(t, "\n")); err == nil {
			t.Fatal("ownNamespace with an empty file and no override returned nil error")
		}
	})
	t.Run("a missing file is an error", func(t *testing.T) {
		if _, err := ownNamespace("", filepath.Join(t.TempDir(), "absent")); err == nil {
			t.Fatal("ownNamespace with no file and no override returned nil error")
		}
	})
}

// TestRunSweepLoop confirms a loop sweeps when it starts and when woken, while one blocked in its sweep leaves another loop running, and a draining replica sweeps nothing.
func TestRunSweepLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	blocked, unblock := make(chan struct{}, 1), make(chan struct{})
	defer close(unblock)
	go runSweepLoop(ctx, "blocked", func(context.Context) (int, error) {
		blocked <- struct{}{}
		<-unblock
		return 0, nil
	}, time.Hour, nil, nil)
	<-blocked

	swept, wake := make(chan struct{}, 2), make(chan struct{})
	go runSweepLoop(ctx, "woken", func(context.Context) (int, error) {
		swept <- struct{}{}
		return 0, nil
	}, time.Hour, wake, nil)
	<-swept
	wake <- struct{}{}
	<-swept

	draining := &atomic.Bool{}
	draining.Store(true)
	drained, drainedWake := make(chan struct{}, 1), make(chan struct{})
	go runSweepLoop(ctx, "draining", func(context.Context) (int, error) {
		drained <- struct{}{}
		return 0, nil
	}, time.Hour, drainedWake, draining.Load)
	drainedWake <- struct{}{}
	drainedWake <- struct{}{}
	select {
	case <-drained:
		t.Error("a draining replica swept, want no sweep")
	default:
	}
}

// TestPodExists_ReadsWithoutResourceVersion confirms the pod read stays a get without a resource version, which Kubernetes serves as a consistent read that salvaging relies on.
func TestPodExists_ReadsWithoutResourceVersion(t *testing.T) {
	src, err := os.ReadFile("salvage.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "Pods(namespace).Get(ctx, podName, metav1.GetOptions{})") || strings.Contains(string(src), "ResourceVersion") {
		t.Error("salvage.go must read the pod with empty GetOptions, so Kubernetes serves the most recent pod")
	}
}
