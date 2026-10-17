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

// Command chat-agent answers the user via a llama.cpp completion server, asks
// reviewer-agent for a second opinion through kagent's A2A gateway, and
// replies with both plus the running log.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"iter"
	"log"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2aclient/agentcard"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/ktock/checkpointd/examples/kagent-agent-crash-demo/internal/kagentapp"
)

var (
	llamaAddr     = flag.String("llama-addr", "127.0.0.1:8080", "address of the llama.cpp completion server")
	reviewerAgent = flag.String("reviewer-agent", "kagent-agent-crash-demo/reviewer-agent", "namespace/name of reviewer-agent, whose card kagent's A2A gateway serves")
	ledgerAddr    = flag.String("ledger-addr", "127.0.0.1:8080", "address of the crash ledger that limits chat-agent to one crash per turn")
)

func main() {
	flag.Parse()
	if err := kagentapp.Serve(a2asrv.AgentExecutorFunc(chatAgent)); err != nil {
		log.Fatal(err)
	}
}

// history is this actor's running conversation, used both to build the next
// chat-completions request and to render the user-facing conversation log.
var history []turn

// errTurnCanceled reports that checkpointd answered the reviewer call with the task's cancellation.
var errTurnCanceled = errors.New("task canceled")

func chatAgent(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		// kagent's runtime records a new task before any other update to it.
		if execCtx.StoredTask == nil && !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
			return
		}
		in := text(execCtx.Message)

		messages := buildMessages("You are a helpful, concise assistant. Keep answers to one short sentence.", history, in)
		myAnswer, err := complete(ctx, *llamaAddr, messages)
		if err != nil {
			yield(nil, fmt.Errorf("llama completion: %w", err))
			return
		}

		reviewerAnswer, err := askReviewer(ctx, execCtx, in, myAnswer)
		if errors.Is(err, errTurnCanceled) {
			// A failed turn would be retried, so the cancellation is reported as a task state.
			yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCanceled, nil), nil)
			return
		}
		if err != nil {
			yield(nil, err)
			return
		}

		if err := maybeCrash(ctx, messageID(execCtx.Message)); err != nil {
			yield(nil, err)
			return
		}

		history = append(history, turn{User: in, Assistant: myAnswer, Reviewer: reviewerAnswer})
		reply := fmt.Sprintf("Assistant: %s\nReviewer: %s\n\n--- conversation log from process memory ---\n%s",
			myAnswer, reviewerAnswer, conversationLog(history))
		msg := a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart(reply))
		msg.ContextID, msg.TaskID = execCtx.ContextID, execCtx.TaskID
		yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateInputRequired, msg), nil)
	}
}

// conversationLog renders history as the user-facing conversation log.
func conversationLog(history []turn) string {
	turns := make([]string, len(history))
	for i, t := range history {
		turns[i] = fmt.Sprintf("[%d]\nUser: %s\nAssistant: %s\nReviewer: %s", i, t.User, t.Assistant, t.Reviewer)
	}
	return strings.Join(turns, "\n------------------------\n")
}

// maybeCrash panics this process on roughly half the turns, but only the first time it is asked about each turn,
// simulating chat-agent crashing on its own mid-turn right after it asked reviewer-agent.
func maybeCrash(ctx context.Context, turn string) error {
	if turn == "" || time.Now().UnixNano()&1 != 0 {
		return nil
	}
	first, err := claimCrash(ctx, *ledgerAddr, turn)
	if err != nil {
		return err
	}
	if !first {
		log.Printf("chat-agent already crashed on this turn, so it carries on")
		return nil
	}
	log.Printf("CRASH: chat-agent self-destructing after asking the reviewer")
	// a2a-go recovers a panic in the executor and fails the task instead, so the panic runs on its own goroutine to kill the process.
	go panic("self-destructing kagent-agent-crash-demo")
	select {}
}

// askReviewer sends reviewer-agent the user's input plus this agent's answer, addressed by the card kagent's A2A gateway serves.
func askReviewer(ctx context.Context, execCtx *a2asrv.ExecutorContext, in, myAnswer string) (string, error) {
	cardURL := kagentapp.AgentCardURL(*reviewerAgent)
	card, err := agentcard.DefaultResolver.Resolve(ctx, cardURL)
	if err != nil {
		return "", fmt.Errorf("resolving reviewer-agent's AgentCard from %s: %w", cardURL, err)
	}
	client, err := a2aclient.NewFromCard(ctx, card, kagentapp.ClientOptions(execCtx)...)
	if err != nil {
		return "", fmt.Errorf("connecting to reviewer-agent: %w", err)
	}
	ask := fmt.Sprintf("User asked %q and an assistant answered as %q. What's your take as a reviewer?", in, myAnswer)
	res, err := client.SendMessage(ctx, &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(ask)),
	})
	if err != nil {
		return "", fmt.Errorf("SendMessage to reviewer-agent: %w", err)
	}
	task, ok := res.(*a2a.Task)
	if ok && task.Status.State == a2a.TaskStateCanceled {
		return "", errTurnCanceled
	}
	if !ok || task.Status.Message == nil || len(task.Status.Message.Parts) == 0 {
		return "", fmt.Errorf("reviewer-agent returned an unexpected reply shape: %T", res)
	}
	return task.Status.Message.Parts[0].Text(), nil
}

// messageID returns msg's ID, which identifies the turn and stays the same when the turn is retried, or "" if there is none.
func messageID(msg *a2a.Message) string {
	if msg == nil {
		return ""
	}
	return msg.ID
}

// text returns the text of msg's first part, or "" if there is none.
func text(msg *a2a.Message) string {
	if msg == nil || len(msg.Parts) == 0 {
		return ""
	}
	return msg.Parts[0].Text()
}
