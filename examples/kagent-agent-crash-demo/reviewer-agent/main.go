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

// Command reviewer-agent gives a second opinion on chat-agent's answer,
// using the same stateless llama.cpp completion server.
package main

import (
	"context"
	"flag"
	"fmt"
	"iter"
	"log"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/ktock/checkpointd/examples/kagent-agent-crash-demo/internal/kagentapp"
)

var llamaAddr = flag.String("llama-addr", "127.0.0.1:8080", "address of the llama.cpp completion server")

func main() {
	flag.Parse()
	if err := kagentapp.Serve(a2asrv.AgentExecutorFunc(reviewerAgent)); err != nil {
		log.Fatal(err)
	}
}

// history is this actor's running conversation, used to build the next chat-completions request.
var history []turn

func reviewerAgent(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		// kagent's runtime records a new task before any other update to it.
		if execCtx.StoredTask == nil && !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
			return
		}
		in := text(execCtx.Message)
		messages := buildMessages("You are a thoughtful reviewer. Give a brief, one- or two-sentence second opinion on the assistant's answer.", history, in)
		out, err := complete(ctx, *llamaAddr, messages)
		if err != nil {
			yield(nil, fmt.Errorf("llama completion: %w", err))
			return
		}
		history = append(history, turn{User: in, Assistant: out})
		msg := a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(out))
		msg.ContextID, msg.TaskID = execCtx.ContextID, execCtx.TaskID
		yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCompleted, msg), nil)
	}
}

// text returns the text of msg's first part, or "" if there is none.
func text(msg *a2a.Message) string {
	if msg == nil || len(msg.Parts) == 0 {
		return ""
	}
	return msg.Parts[0].Text()
}
