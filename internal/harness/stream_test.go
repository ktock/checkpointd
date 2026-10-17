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
	"io"
	"testing"
	"time"

	"github.com/ktock/checkpointd/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// scriptedStream returns its responses in order, then blocks like a stream whose peer went silent.
type scriptedStream struct {
	grpc.ClientStream
	responses []*proto.HarnessResponse
}

func (s *scriptedStream) Send(*proto.HarnessRequest) error { return nil }
func (s *scriptedStream) CloseSend() error                 { return nil }

func (s *scriptedStream) Recv() (*proto.HarnessResponse, error) {
	if len(s.responses) == 0 {
		select {}
	}
	resp := s.responses[0]
	s.responses = s.responses[1:]
	return resp, nil
}

type nopHandler struct{}

func (nopHandler) OnMessage(context.Context, string, *proto.Step) error { return nil }
func (nopHandler) OnComplete(context.Context, string) error             { return nil }

// TestDrainStream_SilentAfterHeartbeat confirms a harness that sent a heartbeat and then went silent is treated as gone.
func TestDrainStream_SilentAfterHeartbeat(t *testing.T) {
	old := HeartbeatTimeout
	HeartbeatTimeout = 50 * time.Millisecond
	t.Cleanup(func() { HeartbeatTimeout = old })

	stream := &scriptedStream{responses: []*proto.HarnessResponse{{Type: &proto.HarnessResponse_Heartbeat{Heartbeat: &proto.HarnessHeartbeat{}}}}}
	err := DrainHeartbeatStream(context.Background(), stream, "exec", nopHandler{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("DrainHeartbeatStream = %v, want Unavailable once the heartbeats stop", err)
	}
}

// TestDrainHeartbeatStream_SilentFromTheStart confirms a harness that dies before its first heartbeat is treated as gone too.
func TestDrainHeartbeatStream_SilentFromTheStart(t *testing.T) {
	old := HeartbeatTimeout
	HeartbeatTimeout = 50 * time.Millisecond
	t.Cleanup(func() { HeartbeatTimeout = old })

	err := DrainHeartbeatStream(context.Background(), &scriptedStream{}, "exec", nopHandler{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("DrainHeartbeatStream = %v, want Unavailable", err)
	}
}

// TestDrainStream_NoTimeout confirms a direct connection is left to its transport, however long the harness stays silent.
func TestDrainStream_NoTimeout(t *testing.T) {
	old := HeartbeatTimeout
	HeartbeatTimeout = time.Millisecond
	t.Cleanup(func() { HeartbeatTimeout = old })

	stream := &slowStream{endingStream: endingStream{scriptedStream{responses: []*proto.HarnessResponse{{Type: &proto.HarnessResponse_End{End: &proto.HarnessEnd{State: proto.State_STATE_COMPLETED}}}}}}, delay: 50 * time.Millisecond}
	if err := DrainStream(context.Background(), stream, "exec", nopHandler{}); err != nil {
		t.Fatalf("DrainStream = %v, want success", err)
	}
}

// slowStream delays every read.
type slowStream struct {
	endingStream
	delay time.Duration
}

func (s *slowStream) Recv() (*proto.HarnessResponse, error) {
	time.Sleep(s.delay)
	return s.endingStream.Recv()
}

// TestDrainStream_HeartbeatsThenEnd confirms heartbeats do not disturb a turn that ends normally.
func TestDrainStream_HeartbeatsThenEnd(t *testing.T) {
	heartbeat := &proto.HarnessResponse{Type: &proto.HarnessResponse_Heartbeat{Heartbeat: &proto.HarnessHeartbeat{}}}
	stream := &endingStream{scriptedStream{responses: []*proto.HarnessResponse{heartbeat, heartbeat,
		{Type: &proto.HarnessResponse_End{End: &proto.HarnessEnd{State: proto.State_STATE_COMPLETED}}}}}}
	if err := DrainStream(context.Background(), stream, "exec", nopHandler{}); err != nil {
		t.Fatalf("DrainStream = %v, want success", err)
	}
}

// endingStream reports io.EOF once its responses run out.
type endingStream struct{ scriptedStream }

func (s *endingStream) Recv() (*proto.HarnessResponse, error) {
	if len(s.responses) == 0 {
		return nil, io.EOF
	}
	return s.scriptedStream.Recv()
}
