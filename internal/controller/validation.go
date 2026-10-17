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

package controller

import (
	"errors"
	"fmt"
	"regexp"
)

// validIDRegex also accepts one "/" between two segments, since a kagent Agent's ID is its namespace/name.
// It also accepts one "@" and a revision after the name, since an agent's earlier revisions keep their own harnesses.
var validIDRegex = regexp.MustCompile(`^[A-Za-z0-9\-_]+(/[A-Za-z0-9\-_]+)?(@[A-Za-z0-9]+)?$`)

// validateID checks if a harness ID contains allowed characters.
func validateID(id string) error {
	if id == "" {
		return errors.New("empty ID")
	}

	if !validIDRegex.MatchString(id) {
		return fmt.Errorf("invalid harness ID %q: must only contain A-Z, a-z, 0-9, -, and _, optionally as namespace/name", id)
	}

	return nil
}
