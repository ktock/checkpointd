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

import "testing"

// TestClaimIncarnation confirms a process adopts only its first token, and an empty claim only asks.
func TestClaimIncarnation(t *testing.T) {
	t.Cleanup(func() { incarnation.token = "" })
	if got := ClaimIncarnation(""); got != "" {
		t.Fatalf("a fresh process holds %q, want none", got)
	}
	if got := ClaimIncarnation("token-1"); got != "token-1" {
		t.Fatalf("ClaimIncarnation(token-1) = %q, want it adopted", got)
	}
	if got := ClaimIncarnation("token-2"); got != "token-1" {
		t.Fatalf("ClaimIncarnation(token-2) = %q, want the first token kept", got)
	}
}
