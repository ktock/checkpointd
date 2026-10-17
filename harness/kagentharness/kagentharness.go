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

// Package kagentharness serves a kagent runtime's executor through checkpointd's harness in place of kagent's A2A server.
package kagentharness

import (
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/ktock/checkpointd/harness"
	"github.com/ktock/checkpointd/proto"
)

// readyAddr is where kagent's runtime serves the /readyz probe Substrate polls on every wakeup.
const readyAddr = ":8081"

// Serve serves h on port in place of kagent's A2A server, plus kagent's /readyz probe.
func Serve(port string, h proto.HarnessServiceServer) error {
	// Substrate may take the golden snapshot as soon as /readyz answers, so the harness listener is bound first.
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return fmt.Errorf("listen on :%s: %w", port, err)
	}
	ready := &http.Server{Addr: readyAddr, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	})}
	readyErr := make(chan error, 1)
	go func() { readyErr <- ready.ListenAndServe() }()
	err = harness.ServeListener(lis, h)
	if closeErr := ready.Close(); closeErr != nil {
		err = errors.Join(err, closeErr)
	}
	if serveErr := <-readyErr; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(err, serveErr)
	}
	return err
}

// ServeExecutor serves executor on port through checkpointd's harness.
func ServeExecutor(port string, executor a2asrv.AgentExecutor) error {
	return Serve(port, harness.NewAgentHarness(executor))
}
