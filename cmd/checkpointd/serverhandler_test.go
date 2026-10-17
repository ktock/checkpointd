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

package main

import (
	"bytes"
	"context"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/ktock/checkpointd/internal/harness"
	"github.com/ktock/checkpointd/internal/hop"
)

// TestSessionTestsDriveThisHandler confirms the session package's tests drive a copy of serverRequestHandler with the same methods and bodies, so they test the server's real routing.
func TestSessionTestsDriveThisHandler(t *testing.T) {
	ours := handlerMethods(t, "serverhandler.go", func(s string) string {
		for _, q := range []string{"session.SessionsManager", "session.Recorder", "session.BuiltinTaskStore"} {
			s = strings.ReplaceAll(s, q, strings.TrimPrefix(q, "session."))
		}
		return s
	})
	theirs := handlerMethods(t, "session/sessions_test.go", func(s string) string { return s })
	for name, body := range ours {
		if theirs[name] != body {
			t.Errorf("session/sessions_test.go's %s differs from serverhandler.go's, so the session tests no longer drive the real handler", name)
		}
	}
}

// handlerMethods returns the printed body of every serverRequestHandler method in file that the session tests use, after normalize.
func handlerMethods(t *testing.T, file string, normalize func(string) string) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, file, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	methods := map[string]string{}
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || fn.Body == nil {
			continue
		}
		star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
		if !ok || star.X.(*ast.Ident).Name != "serverRequestHandler" {
			continue
		}
		// The A2A methods the server doesn't support answer an error and touch no session.
		if strings.Contains(fn.Name.Name, "Push") || strings.Contains(fn.Name.Name, "Stream") || fn.Name.Name == "SubscribeToTask" || fn.Name.Name == "GetExtendedAgentCard" || fn.Name.Name == "endIdleSession" {
			continue
		}
		var buf bytes.Buffer
		fn.Doc = nil
		if err := format.Node(&buf, fset, fn); err != nil {
			t.Fatal(err)
		}
		methods[fn.Name.Name] = normalize(buf.String())
	}
	return methods
}

// TestServerRequestHandler_ListTasks_ScopedToOwnAgent confirms ListTasks lists only the tasks of the handler's own agent.
func TestServerRequestHandler_ListTasks_ScopedToOwnAgent(t *testing.T) {
	a := &fakeHarness{respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return taskReply(in, "a", "", a2a.TaskStateCompleted, "done-a"), nil
	}}
	b := &fakeHarness{respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return taskReply(in, "b", "", a2a.TaskStateCompleted, "done-b"), nil
	}}
	ss, recorder, _ := newTestSessions(t, map[string]harness.Harness{"a": a, "b": b})
	hA := &serverRequestHandler{agent: "a", sessions: ss, recorder: recorder}
	hB := &serverRequestHandler{agent: "b", sessions: ss, recorder: recorder}
	resA, err := hA.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))})
	if err != nil {
		t.Fatalf("SendMessage (a): %v", err)
	}
	taskA := resA.(*a2a.Task)
	if _, err := hB.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}); err != nil {
		t.Fatalf("SendMessage (b): %v", err)
	}
	listA, err := hA.ListTasks(context.Background(), &a2a.ListTasksRequest{})
	if err != nil {
		t.Fatalf("ListTasks (a): %v", err)
	}
	if len(listA.Tasks) != 1 || listA.Tasks[0].ID != taskA.ID {
		t.Errorf("agent a's ListTasks = %+v, want only its own task %s", listA.Tasks, taskA.ID)
	}
}

// TestServerRequestHandler_ListTasks_MessageOnlyReplyHasNoTask confirms a first agent that answers with a message leaves ListTasks nothing to list.
func TestServerRequestHandler_ListTasks_MessageOnlyReplyHasNoTask(t *testing.T) {
	a := &fakeHarness{respond: func(in *hop.Envelope) (*hop.Envelope, error) {
		return replyFrom(in, "a", "", "Direct message response"), nil
	}}
	ss, recorder, _ := newTestSessions(t, map[string]harness.Harness{"a": a})
	h := &serverRequestHandler{agent: "a", sessions: ss, recorder: recorder}
	if _, err := h.SendMessage(context.Background(), &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("seed"))}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	listed, err := h.ListTasks(context.Background(), &a2a.ListTasksRequest{})
	if err != nil {
		t.Fatalf("ListTasks: %v", err)
	}
	if len(listed.Tasks) != 0 {
		t.Errorf("ListTasks = %+v, want no tasks", listed.Tasks)
	}
}
