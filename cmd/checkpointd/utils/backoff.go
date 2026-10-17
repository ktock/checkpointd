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
	"time"

	"github.com/ktock/checkpointd/internal/controller"
)

// Backoff is the delay between attempts of one retried action, which it tracks per class of error.
type Backoff struct {
	// notFound backs off in the Kubernetes's crash-loop-like way. (10s, 20s, 40s, ..., 5m)
	notFound time.Duration
	// connFail backs off in the faster way with capped low (1s, 2s, 4s, ..., 30s)
	connFail time.Duration
}

const (
	notFoundInitialRetryDelay = 10 * time.Second
	notFoundMaxRetryDelay     = 5 * time.Minute

	connFailInitialRetryDelay = 1 * time.Second
	connFailMaxRetryDelay     = 30 * time.Second
)

// Next returns the delay before the attempt after one that failed with err, advancing the delay of err's class: a harness that isn't found yet, or any other failure.
func (b *Backoff) Next(err error) time.Duration {
	if errors.Is(err, controller.ErrHarnessNotFound) {
		b.notFound = advanceDelay(b.notFound, notFoundInitialRetryDelay, notFoundMaxRetryDelay)
		return b.notFound
	}
	b.connFail = advanceDelay(b.connFail, connFailInitialRetryDelay, connFailMaxRetryDelay)
	return b.connFail
}

// advanceDelay returns initial for a class's first failure, and double current up to max after that.
func advanceDelay(current, initial, max time.Duration) time.Duration {
	if current == 0 {
		return initial
	}
	next := current * 2
	if next > max {
		next = max
	}
	return next
}
