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

package harness

import (
	"sync"
	"time"

	"github.com/ktock/checkpointd/proto"
)

// heartbeatInterval is how often a running turn tells checkpointd this process is alive.
const heartbeatInterval = 5 * time.Second

// HeartbeatStream serializes a turn's sends with the heartbeats sent alongside them.
type HeartbeatStream struct {
	proto.HarnessService_ConnectServer
	mu sync.Mutex
}

// Send sends resp, one send at a time.
func (s *HeartbeatStream) Send(resp *proto.HarnessResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.HarnessService_ConnectServer.Send(resp)
}

// Start sends heartbeats until the returned function is called.
// The first one goes out right away, so checkpointd watches even a turn whose process dies in its first moments.
func (s *HeartbeatStream) Start(convID string) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})
	heartbeat := &proto.HarnessResponse{ConversationId: convID, Type: &proto.HarnessResponse_Heartbeat{Heartbeat: &proto.HarnessHeartbeat{}}}
	go func() {
		defer close(stopped)
		t := time.NewTicker(heartbeatInterval)
		defer t.Stop()
		for {
			if err := s.Send(heartbeat); err != nil {
				return
			}
			select {
			case <-done:
				return
			case <-t.C:
			}
		}
	}()
	// Waiting for the goroutine keeps it from sending after Connect returned.
	return func() {
		close(done)
		<-stopped
	}
}
