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
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ktock/checkpointd/cmd/checkpointd/utils"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// serviceAccountNamespaceFile is where Kubernetes tells a pod its own namespace.
const serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// ownNamespace returns the Kubernetes namespace checkpointd's own pods run in, preferring the --namespace override over the namespace file.
func ownNamespace(override, namespaceFile string) (string, error) {
	if override != "" {
		return override, nil
	}
	b, err := os.ReadFile(namespaceFile)
	if err != nil {
		return "", fmt.Errorf("finding this pod's own namespace (set --namespace to override): %w", err)
	}
	ns := strings.TrimSpace(string(b))
	if ns == "" {
		return "", fmt.Errorf("%s is empty (set --namespace to override)", namespaceFile)
	}
	return ns, nil
}

// podExistenceChecker abstracts the real Kubernetes Pod check the salvage
// sweep needs, so its own logic can be unit tested against a fake, with no
// real API server needed.
type podExistenceChecker interface {
	// PodExists reports whether a pod named podName, with exactly uid,
	// currently exists and is not Failed. Any other error (timeout,
	// forbidden, etc.) is returned as a non-nil err and MUST NOT be
	// treated as "not alive" by the caller.
	PodExists(ctx context.Context, namespace, podName, uid string) (bool, error)
}

// clientsetPodExistenceChecker is podExistenceChecker's real,
// client-go-backed implementation.
type clientsetPodExistenceChecker struct {
	cs kubernetes.Interface
}

// newPodExistenceChecker authenticates as checkpointd-server's own
// ServiceAccount.
func newPodExistenceChecker() (podExistenceChecker, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("loading in-cluster Kubernetes config (salvage requires a real cluster): %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("building Kubernetes clientset: %w", err)
	}
	return &clientsetPodExistenceChecker{cs: cs}, nil
}

func (c *clientsetPodExistenceChecker) PodExists(ctx context.Context, namespace, podName, uid string) (bool, error) {
	// A get without a resource version is a consistent read, which salvaging another replica's sessions relies on, so it never sets one.
	pod, err := c.cs.CoreV1().Pods(namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("getting pod %s/%s: %w", namespace, podName, err)
	}
	if string(pod.UID) != uid {
		return false, nil
	}
	return pod.Status.Phase != corev1.PodFailed, nil
}

// runSweepLoop runs sweep every interval, and at once whenever wake fires, until ctx ends.
// A draining replica takes no new sessions, so it skips sweeps and leaves the sessions to other replicas.
func runSweepLoop(ctx context.Context, name string, sweep func(context.Context) (int, error), interval time.Duration, wake <-chan struct{}, draining func() bool) {
	sweepOnce := func() {
		if draining != nil && draining() {
			return
		}
		n, err := sweep(ctx)
		if err != nil {
			utils.Infof("%s: sweep failed: %v", name, err)
			return
		}
		if n > 0 {
			utils.Infof("%s: claimed and resumed %d session(s)", name, n)
		}
	}
	sweepOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweepOnce()
		case <-wake:
			sweepOnce()
		}
	}
}
