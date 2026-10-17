# Copyright 2026 checkpointd authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# subtest_cancel_task confirms CancelTask against a task that's actively
# RUNNING (not paused at InputRequired) runs it to its end and keeps its context's
# session, so the context takes its next task on the same actors.
subtest_cancel_task() {
  local CANCEL_WAIT_ID="cancel-task-$(date +%s)"

  log "sending a long-poll request that never gets notified -- it stays actively RUNNING (long-poll's own retry loop against long-wait), not paused at InputRequired, until it's canceled below"
  local send_out task_id context_id
  send_out="$(a2a_cli send --immediate "$LONG_POLL_URL" -o json "$CANCEL_WAIT_ID")" || fail "a2a send failed"
  task_id="$(echo "$send_out" | jq -r '.id // empty')"
  [[ -n "$task_id" && "$task_id" != "null" ]] || fail "a2a send did not return a task id (output: $send_out)"
  context_id="$(taskContext "$send_out")"
  [[ -n "$context_id" ]] || fail "a2a send did not return a context id (output: $send_out)"
  log "  task $task_id submitted (context $context_id)"

  pollTaskNotTerminal "$LONG_POLL_URL" "$task_id" "$context_id" \
    || { dump_checkpointd_server_logs; fail "task $task_id never reached a non-terminal (actively RUNNING) state"; }
  log "  task $task_id is actively RUNNING"

  log "confirming both actors this task visits (long-poll itself, and long-wait) exist before canceling"
  local poll_actor wait_actor
  poll_actor="$(actorName "$context_id" long-poll)"
  wait_actor="$(actorName "$context_id" long-wait)"
  local found=0 i actors_json
  for i in $(seq 1 60); do
    actors_json="$(run_kubectl_ate get actors -a "$ATESPACE" -o json 2>/dev/null)"
    if echo "$actors_json" | jq -e --arg a "$poll_actor" --arg b "$wait_actor" \
        '(.actors // []) as $actors | ($actors | any(.metadata.name == $a)) and ($actors | any(.metadata.name == $b))' >/dev/null 2>&1; then
      found=1
      break
    fi
    sleep 2
  done
  [[ "$found" == "1" ]] || fail "task $task_id: expected both actors $poll_actor and $wait_actor to exist before cancellation, but at least one never appeared"
  log "  both actors ($poll_actor, $wait_actor) confirmed present"

  log "canceling task $task_id while it's still actively RUNNING (not paused)"
  local cancel_out
  # CancelTask waits until the task ends, as a2a-go's server does, which is once long-poll answers the cancellation of its waiting call.
  cancel_out="$(a2a_cli cancel "$LONG_POLL_URL" "$task_id" -o json)" || { dumpAllCheckpointdServerLogs; fail "a2a cancel failed"; }
  [[ "$(echo "$cancel_out" | jq -r '.status.state')" == "TASK_STATE_CANCELED" ]] \
    || fail "CancelTask's own response status.state = '$(echo "$cancel_out" | jq -r '.status.state')', want TASK_STATE_CANCELED once the canceled task ended (full response: $cancel_out)"
  log "  CancelTask returned once checkpointd answered long-poll's waiting call with the cancellation and the task ended"

  log "sending the context's next task, which runs only once the canceled task ended"
  local next_out next_id=""
  for i in $(seq 1 60); do
    if next_out="$("$A2A_CLI" --transport jsonrpc --timeout 120s send --immediate "$LONG_POLL_URL" -o json --context "$context_id" "$CANCEL_WAIT_ID-next" 2>/dev/null)"; then
      next_id="$(echo "$next_out" | jq -r '.id // empty')"
      break
    fi
    sleep 3
  done
  [[ -n "$next_id" ]] || { dumpAllCheckpointdServerLogs; fail "context $context_id never took its next task after task $task_id was canceled -- the canceled task never ended"; }
  [[ "$(taskContext "$next_out")" == "$context_id" ]] || fail "the next task $next_id ran in context '$(taskContext "$next_out")', want $context_id"
  log "  the context's next task $next_id started in the same session"

  actors_json="$(run_kubectl_ate get actors -a "$ATESPACE" -o json 2>/dev/null)"
  echo "$actors_json" | jq -e --arg a "$poll_actor" --arg b "$wait_actor" \
      '(.actors // []) as $actors | ($actors | any(.metadata.name == $a)) and ($actors | any(.metadata.name == $b))' >/dev/null 2>&1 \
    || fail "task $task_id: actors $poll_actor/$wait_actor were deleted, but every actor of a session lives until the session ends"
  log "  both actors were kept for the context"

  log "confirming GetTask still reports Canceled after the context's next task started"
  local final_out
  final_out="$(a2a_cli get task "$LONG_POLL_URL" "$task_id" -o json)" || fail "GetTask after cancellation failed"
  [[ "$(echo "$final_out" | jq -r '.status.state')" == "TASK_STATE_CANCELED" ]] \
    || fail "task $task_id status = '$(echo "$final_out" | jq -r '.status.state')', want TASK_STATE_CANCELED (full response: $final_out)"
  log "  task $task_id correctly stayed Canceled"

  a2a_cli cancel "$LONG_POLL_URL" "$next_id" -o json >/dev/null || fail "canceling the next task $next_id failed"
}
