// Copyright 2026 Google LLC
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
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ktock/checkpointd/proto"
)

// HeartbeatTimeout is how long a harness may stay silent before it is considered gone.
var HeartbeatTimeout = 30 * time.Second

// DrainStream reads from the harness gRPC stream until io.EOF, dispatching messages
// to the handler, and returns the final execution status.
// It suits a direct connection, whose transport reports a dead harness.
func DrainStream(ctx context.Context, stream proto.HarnessService_ConnectClient, execID string, handler Handler) error {
	return drainStream(ctx, stream, execID, handler, stream.Recv)
}

// DrainHeartbeatStream is DrainStream for a harness behind a proxy that can keep the connection alive after the harness died.
// Silence longer than HeartbeatTimeout means the harness process is gone, from the moment the stream opens, so the stream is abandoned with an Unavailable error.
func DrainHeartbeatStream(ctx context.Context, stream proto.HarnessService_ConnectClient, execID string, handler Handler) error {
	type recvResult struct {
		resp *proto.HarnessResponse
		err  error
	}
	results := make(chan recvResult, 1)
	return drainStream(ctx, stream, execID, handler, func() (*proto.HarnessResponse, error) {
		go func() {
			resp, err := stream.Recv()
			results <- recvResult{resp, err}
		}()
		select {
		case r := <-results:
			return r.resp, r.err
		case <-time.After(HeartbeatTimeout):
			return nil, status.Errorf(codes.Unavailable, "harness sent nothing for %s, so its process is gone", HeartbeatTimeout)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
}

// drainStream dispatches what recv reads from stream until io.EOF.
func drainStream(ctx context.Context, stream proto.HarnessService_ConnectClient, execID string, handler Handler, recv func() (*proto.HarnessResponse, error)) error {
	var endState proto.State
	var endErr error
	hasEnd := false

	for {
		resp, err := recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("gRPC harness streaming failure: %w", err)
		}

		switch payload := resp.Type.(type) {
		case *proto.HarnessResponse_Heartbeat:
		case *proto.HarnessResponse_Outputs:
			for _, step := range payload.Outputs.Steps {
				if err := handler.OnMessage(ctx, execID, step); err != nil {
					return fmt.Errorf("failed to dispatch streamed output: %w", err)
				}
			}
		case *proto.HarnessResponse_End:
			hasEnd = true
			endState = payload.End.GetState()
			if endState == proto.State_STATE_FAILED {
				if errDetail := payload.End.GetError(); errDetail != nil {
					endErr = fmt.Errorf("harness failed: [%d] %s", errDetail.GetCode(), errDetail.GetDescription())
				} else {
					endErr = fmt.Errorf("harness failed with no error details")
				}
			}
		}
	}

	if !hasEnd {
		return fmt.Errorf("harness stream ended without HarnessEnd frame")
	}
	if endState == proto.State_STATE_FAILED {
		return endErr
	}
	return handler.OnComplete(ctx, execID)
}
