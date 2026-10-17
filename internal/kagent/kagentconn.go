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
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// DefaultTokenFile is where checkpointd's pod mounts its ServiceAccount token for kagent's audience.
const DefaultTokenFile = "/var/run/secrets/kagent/token"

// dialKagent dials kagent's gRPC API at addr, sending the ServiceAccount token in tokenFile with every call.
func dialKagent(addr, tokenFile string) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(serviceAccountToken{file: tokenFile}))
	if err != nil {
		return nil, fmt.Errorf("dialing kagent at %s: %w", addr, err)
	}
	return conn, nil
}

// serviceAccountToken authenticates calls to kagent as the ServiceAccount whose projected token is in file.
// The kubelet rotates the token in place, so every call reads it again.
type serviceAccountToken struct{ file string }

func (s serviceAccountToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	token, err := os.ReadFile(s.file)
	if err != nil {
		return nil, fmt.Errorf("reading kagent ServiceAccount token: %w", err)
	}
	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(token))}, nil
}

// RequireTransportSecurity allows plaintext, since kagent's in-cluster gRPC API serves it.
func (serviceAccountToken) RequireTransportSecurity() bool { return false }
