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
	"context"
	"sync"

	"github.com/ktock/checkpointd/proto"
)

// incarnation is the token checkpointd stamped this process with, which lives only in memory so a fresh boot loses it.
var incarnation struct {
	mu    sync.Mutex
	token string
}

// ClaimIncarnation makes this process adopt token when it holds none, and returns the token it holds.
func ClaimIncarnation(token string) string {
	incarnation.mu.Lock()
	defer incarnation.mu.Unlock()
	if incarnation.token == "" {
		incarnation.token = token
	}
	return incarnation.token
}

// ClaimIncarnation implements proto.HarnessServiceServer.
func (rt *actorRuntime) ClaimIncarnation(_ context.Context, req *proto.ClaimIncarnationRequest) (*proto.ClaimIncarnationResponse, error) {
	return &proto.ClaimIncarnationResponse{Token: ClaimIncarnation(req.GetToken())}, nil
}
