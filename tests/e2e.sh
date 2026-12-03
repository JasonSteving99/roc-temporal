#!/usr/bin/env bash
# End-to-end tests: build tests/e2e with roc-temporal, run the worker against a Temporal server,
# and check each guarantee against the workflow history.
#
# Needs: roc (0.1.0) and temporal (CLI) on PATH or in $ROC / $TEMPORAL, python3, a built
# roc-temporal (cargo build in host/). Uses $TEMPORAL_ADDRESS if a server is already running;
# otherwise starts `temporal server start-dev` on a free port and stops it afterwards.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CLI="${ROC_TEMPORAL:-$ROOT/host/target/debug/roc-temporal}"
TEMPORAL="${TEMPORAL:-temporal}"
WORK="$(mktemp -d)"
QUEUE="e2e-$$"
RUN="$$"
PASS=0
FAIL=0
PIDS=()

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

say() { printf '%s\n' "$*"; }
pass() { PASS=$((PASS + 1)); say "  ok   $1"; }
fail() { FAIL=$((FAIL + 1)); say "  FAIL $1"; [ -n "${2:-}" ] && say "       $2"; return 0; }

# ---------------------------------------------------------------- server

export TEMPORAL_ADDRESS="${TEMPORAL_ADDRESS:-localhost:7233}"
if ! "$TEMPORAL" operator cluster health --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1; then
  PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("",0)); print(s.getsockname()[1])')
  export TEMPORAL_ADDRESS="localhost:$PORT"
  say "starting temporal dev server on $TEMPORAL_ADDRESS"
  "$TEMPORAL" server start-dev --headless --port "$PORT" --ui-port $((PORT + 1)) --log-level error >"$WORK/server.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 1 60); do
    "$TEMPORAL" operator cluster health --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1 && break
    sleep 0.5
  done
fi
T() { "$TEMPORAL" --address "$TEMPORAL_ADDRESS" "$@"; }

# ---------------------------------------------------------------- build

say "building tests/e2e"
"$CLI" build "$ROOT/tests/e2e" -o "$WORK/worker"

start_worker() { # log_file [extra args...]
  local log="$1"; shift
  "$WORK/worker" --task-queue "$QUEUE" "$@" >"$log" 2>&1 &
  WORKER_PID=$!
  PIDS+=("$WORKER_PID")
  for _ in $(seq 1 40); do grep -q "worker polling" "$log" 2>/dev/null && return 0; sleep 0.25; done
  say "worker did not start:"; cat "$log"; exit 1
}
stop_worker() { kill "${1:-}" 2>/dev/null || true; wait "${1:-}" 2>/dev/null || true; }

# execute TYPE ID INPUT_JSON -> prints "STATUS<TAB>RESULT_OR_FAILURE"
execute() {
  T workflow execute --type "$1" --task-queue "$QUEUE" --workflow-id "$2" --input "$3" -o json >/dev/null 2>&1 || true
  describe "$2"
}
describe() {
  T workflow show --workflow-id "$1" -o json 2>/dev/null | python3 -c '
import json, sys, base64
events = json.load(sys.stdin)["events"]
last = events[-1]
for key, status in [("workflowExecutionCompletedEventAttributes", "COMPLETED"),
                    ("workflowExecutionFailedEventAttributes", "FAILED")]:
    a = last.get(key)
    if a is not None:
        if status == "COMPLETED":
            p = a["result"]["payloads"][0]
            print(status + "\t" + base64.b64decode(p.get("data", "")).decode())
        else:
            print(status + "\t" + a["failure"]["message"])
        break
else:
    print("RUNNING\t")'
}
# event types in order, space separated, workflow-task events removed
events() {
  T workflow show --workflow-id "$1" -o json | python3 -c '
import json, sys
ev = [e["eventType"].replace("EVENT_TYPE_", "") for e in json.load(sys.stdin)["events"]]
print(" ".join(e for e in ev if not e.startswith("WORKFLOW_TASK_") or e == "WORKFLOW_TASK_FAILED"))'
}
expect_eq() { # name actual expected
  if [ "$2" = "$3" ]; then pass "$1"; else fail "$1" "expected: $3 | got: $2"; fi
}
expect_contains() { # name haystack needle
  case "$2" in *"$3"*) pass "$1" ;; *) fail "$1" "expected to contain: $3 | got: $2" ;; esac
}
expect_order() { # name events first second
  python3 - "$2" "$3" "$4" <<'EOF' && pass "$1" || fail "$1" "expected $3 before $4 in: $2"
import sys
ev, a, b = sys.argv[1].split(), sys.argv[2], sys.argv[3]
sys.exit(0 if a in ev and b in ev and ev.index(a) < ev.index(b) else 1)
EOF
}

# ---------------------------------------------------------------- scenarios

run_suite() { # label
  local L="$1"
  say "scenarios ($L)"

  r=$(execute greeting "greeting-$L-$RUN" '{"name": "e2e", "pause_secs": 1}')
  expect_eq "greeting: activity, durable sleep, activity" "$r" $'COMPLETED\t["Hello, e2e.","Hello, e2e!"]'

  r=$(execute race "race-short-$L-$RUN" '{"timeout_secs": 2}')
  expect_contains "race: timeout wins" "$r" '"timeout"'
  ev=$(events "race-short-$L-$RUN")
  expect_order "race: unfinished activity cancelled before workflow completes" "$ev" ACTIVITY_TASK_CANCELED WORKFLOW_EXECUTION_COMPLETED

  r=$(execute race "race-long-$L-$RUN" '{"timeout_secs": 30}')
  expect_eq "race: all activities finish in completion order" "$r" $'COMPLETED\t["Hello, b after 1000ms","Hello, c after 2500ms","Hello, a after 8000ms"]'
  ev=$(events "race-long-$L-$RUN")
  expect_order "race: unawaited timer cancelled before workflow completes" "$ev" TIMER_CANCELED WORKFLOW_EXECUTION_COMPLETED

  r=$(execute crash "crash-$L-$RUN" '{}')
  expect_eq "crash: fails the workflow" "$r" $'FAILED\tRoc workflow crashed: deliberate crash'

  r=$(execute crash_pending "crash-pending-$L-$RUN" '{}')
  expect_contains "crash with work in flight: fails the workflow" "$r" "deliberate crash with work outstanding"
  ev=$(events "crash-pending-$L-$RUN")
  expect_order "crash with work in flight: activity cancelled first" "$ev" ACTIVITY_TASK_CANCELED WORKFLOW_EXECUTION_FAILED
  expect_order "crash with work in flight: timer cancelled first" "$ev" TIMER_CANCELED WORKFLOW_EXECUTION_FAILED

  r=$(execute retry "retry-$L-$RUN" '{}')
  expect_eq "activity crash: attempt fails, retry succeeds" "$r" $'COMPLETED\t"recovered on attempt 2"'

  r=$(execute fail "fail-$L-$RUN" '{"reason": "testing"}')
  expect_eq "Err(WorkflowErr) fails the workflow" "$r" $'FAILED\tfailed on purpose: testing'

  r=$(execute greeting "bad-input-$L-$RUN" '{"name": 42}')
  expect_contains "invalid workflow input fails cleanly" "$r" "greeting: input is not valid"

  for id in "greeting-$L-$RUN" "race-short-$L-$RUN" "race-long-$L-$RUN" "crash-pending-$L-$RUN" "retry-$L-$RUN"; do
    case "$(events "$id")" in *WORKFLOW_TASK_FAILED*) fail "no workflow task failures in $id" "$(events "$id")" ;; esac
  done
}

start_worker "$WORK/worker-cached.log"
W1=$WORKER_PID
run_suite cached
stop_worker "$W1"

# Every workflow task replays from scratch: suspended Roc fibers are discarded each time.
start_worker "$WORK/worker-evict.log" --max-cached-workflows 0
W2=$WORKER_PID
run_suite evict
stop_worker "$W2"

say "scenarios (worker killed mid-workflow)"
start_worker "$WORK/worker-kill1.log"
W3=$WORKER_PID
KILL_ID="kill-$RUN"
T workflow start --type greeting --task-queue "$QUEUE" --workflow-id "$KILL_ID" --input '{"name": "kill", "pause_secs": 6}' >/dev/null
for _ in $(seq 1 40); do grep -q "first greeting done" "$WORK/worker-kill1.log" && break; sleep 0.25; done
kill -9 "$W3" 2>/dev/null || true
wait "$W3" 2>/dev/null || true
start_worker "$WORK/worker-kill2.log"
W4=$WORKER_PID
T workflow result --workflow-id "$KILL_ID" >/dev/null 2>&1 || true
r=$(describe "$KILL_ID")
expect_eq "worker killed during sleep: workflow completes after restart" "$r" $'COMPLETED\t["Hello, kill.","Hello, kill!"]'
n=$(cat "$WORK"/worker-kill*.log | grep -c "EXEC greet kill" || true)
expect_eq "worker killed during sleep: each activity ran exactly once" "$n" "2"
stop_worker "$W4"

say "graceful shutdown"
start_worker "$WORK/worker-term.log"
W5=$WORKER_PID
kill -TERM "$W5"
for _ in $(seq 1 40); do kill -0 "$W5" 2>/dev/null || break; sleep 0.25; done
if kill -0 "$W5" 2>/dev/null; then fail "SIGTERM stops the worker" "still running"; kill -9 "$W5"; else pass "SIGTERM stops the worker"; fi
expect_contains "SIGTERM shuts down cleanly" "$(cat "$WORK/worker-term.log")" "worker stopped"

say "new project"
"$CLI" init "$WORK/starter" >/dev/null
"$CLI" build "$WORK/starter" >/dev/null 2>&1 && pass "roc-temporal init + build" || fail "roc-temporal init + build"
expect_eq "starter worker registers its workflows and Activities" "$("$WORK/starter/worker" --list | tr '\n' ' ')" "workflows:  greeting, race activities: greet, slow_greet "

say "memory"
leaks=$(cat "$WORK"/worker-*.log | grep -c "LEAK" || true)
expect_eq "no Roc allocations leaked at normal workflow/activity exit" "$leaks" "0"

say ""
say "$PASS passed, $FAIL failed"
if [ "$FAIL" -gt 0 ]; then
  say "worker logs: keeping $WORK"
  trap - EXIT
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  exit 1
fi
