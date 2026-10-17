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

package kagent

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	runtimev1 "github.com/ktock/checkpointd/internal/kagent/runtimev1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// headerRecorder is a TaskStore that records the credentials and Session of every call.
type headerRecorder struct {
	runtimev1.UnimplementedTaskStoreServiceServer
	mu       sync.Mutex
	bearers  []string
	sessions []string
}

func (r *headerRecorder) ListTasks(ctx context.Context, _ *runtimev1.TaskStoreServiceListTasksRequest) (*runtimev1.TaskStoreServiceListTasksResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bearers = append(r.bearers, md.Get("authorization")...)
	r.sessions = append(r.sessions, md.Get(delegatedSessionHeader)...)
	return &runtimev1.TaskStoreServiceListTasksResponse{}, nil
}

// TestRemoteTaskStore_AuthenticatesAsItsServiceAccount confirms every call carries the token file's current ServiceAccount token and names its Session.
func TestRemoteTaskStore_AuthenticatesAsItsServiceAccount(t *testing.T) {
	recorder := &headerRecorder{}
	server := grpc.NewServer()
	runtimev1.RegisterTaskStoreServiceServer(server, recorder)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("token-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := NewRemoteTaskStore(lis.Addr().String(), tokenFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	if _, err := store.SessionExists(ctx, "ns/agent", "session-a"); err != nil {
		t.Fatal(err)
	}
	// The kubelet rotates a projected token in place.
	if err := os.WriteFile(tokenFile, []byte("token-2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SessionExists(ctx, "ns/agent", "session-b"); err != nil {
		t.Fatal(err)
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if want := []string{"Bearer token-1", "Bearer token-2"}; !slices.Equal(recorder.bearers, want) {
		t.Errorf("credentials = %v, want %v", recorder.bearers, want)
	}
	if want := []string{"session-a", "session-b"}; !slices.Equal(recorder.sessions, want) {
		t.Errorf("delegated Sessions = %v, want %v", recorder.sessions, want)
	}
}
