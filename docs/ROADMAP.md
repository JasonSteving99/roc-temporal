# Roadmap

What comes after v0.1, in order, with the design for each. API names follow the other Temporal
SDKs (`execute_activity`, `start_activity`, ...) so the concepts carry over.

Each item lands with end-to-end tests in `tests/e2e.sh`, run on macOS and Linux, cached and with
the workflow cache disabled (every task replays from scratch).

## 1. Signals

Messages sent to a running workflow.

**API.** Signals are declared next to workflows and Activities, and arrive as handles, so they
compose with everything that already works on handles:

```roc
# api/Api.roc
ApproveInput : { approver : Str }
approve : Temporal.SignalDef(ApproveInput)
approve = Temporal.signal("approve")

# workflows.roc: wait for approval or time out
approval = Workflow.next_signal!(Api.approve)               # Handle(ApproveInput)
timeout = Workflow.start_timer!(3600)
winner = Workflow.await_any!([Workflow.id(approval), Workflow.id(timeout)])
```

A registration lists the signals its workflow accepts
(`Workflow.define(Api.order, order!) |> Workflow.accepts(Api.approve)`), so the worker can
declare them to the SDK and reject unknown signal names.

**Host.**
- `RocWorkflow<N>::definition()` reports the workflow's signal names (from the Roc registration,
  through a new `roc_workflow_signals_json` entry point).
- `decode_signal_input` keeps the raw JSON payload; `dispatch_signal` appends it to the run's
  inbox. Signals are delivered in history order, so the inbox is deterministic on replay.
- `next_signal!` returns a handle that resolves from the inbox (immediately if a matching signal
  is already buffered). The driver's poll must also wake when a signal arrives while the fiber is
  waiting on an Activity or timer.
- Signals still buffered when the workflow ends are logged, not silently dropped.

Later: `Workflow.signal_external!(workflow_id, def, input)` to signal other workflows.

## 2. Activity IO: HTTP, environment, files, time

The `activity` platform is where side effects live, so it should be able to do real work.

**API**, in the style of Roc's basic-cli:

```roc
response = Http.send!({ method: Get, url: "https://api.example.com/orders/${id}", headers: [], body: [] })?
Env.var!("API_TOKEN")
File.read_utf8!(path)
Time.now!()                  # fine here; absent from the workflow platform
```

**Host.**
- HTTP via `reqwest` (rustls is already in the dependency tree). An in-flight request races
  against the Activity's cancellation, so cancelling an Activity aborts its HTTP call without
  the Activity having to poll `is_cancelled!`.
- Request/response bodies need `List(U8)` across the Roc ABI (today the host marshals `Str`,
  `List(U64)` and `Try`). Headers and metadata can stay JSON, like payloads.
- Environment, files, wall-clock time and randomness are direct hosted functions.
- Typed heartbeat details (`Activity.heartbeat!(details)` with any JSON-encodable value), and
  `Activity.heartbeat_details!` to resume from the last attempt's progress.

## 3. Workflow state and queries

A query must answer immediately, even while the workflow is suspended deep inside Roc code, and
it cannot run on that suspended fiber. So the state a query reads lives in the host:

```roc
Workflow.publish!(state)     # the workflow's current state, any JSON-encodable value

# api/Api.roc
status : Temporal.QueryDef({}, OrderStatus)
status = Temporal.query("status")

# workflows.roc: query handlers are pure functions of the published state
Workflow.define(Api.order, order!)
|> Workflow.answers(Api.status, |state, {}| state.status)
```

Handlers are `->` functions, so the type system guarantees they have no side effects and cannot
wait. The host runs them outside the workflow fiber (new entry point
`roc_workflow_query(workflow, query, state_json, input_json)`), each with its own arena.
`publish!` is not recorded in history; on replay the workflow re-publishes as it re-runs, so
queries see the same state they would have.

## 4. Updates

An update is a request the workflow handles and answers, possibly after awaiting Activities. Its
handler runs concurrently with the main workflow.

```roc
add_item : Temporal.UpdateDef(Item, Cart)
add_item = Temporal.update("add_item")

Workflow.define(Api.cart, cart!)
|> Workflow.handles(Api.add_item, add_item!)             # Item => Try(Cart, [UpdateErr(Str)])
|> Workflow.validates(Api.add_item, |state, item| ...)   # optional, pure
```

**Host.**
- Each update runs on its own fiber. The driver is restructured from one loop into one driver per
  fiber, each with its own handle table; the SDK already polls `dispatch_update`'s future
  alongside the main run.
- Handlers and the main workflow share state through the host-held state from section 3
  (`Workflow.state!` to read, `publish!` to write), since Roc values on different fibers cannot be
  shared directly.
- Validators are pure functions of the state, like query handlers.
- A workflow does not complete while update handlers are still running
  (`Workflow.all_handlers_finished!` to wait explicitly).

## 5. After that

- Child workflows: `start_child!` / `execute_child!`, typed by `WorkflowDef`.
- Continue-as-new.
- Deterministic time and randomness for workflows: `Workflow.now!`, `Workflow.random!` (from the
  SDK, replay-safe).
- Versioning: `Workflow.patched!(id)`.
- Cleanup on external cancellation/termination (today only return and crash cancel outstanding
  work).
- Replay tests in CI: run saved histories through the SDK's replayer, so a Roc compiler or
  platform change that alters workflow behaviour fails CI.
- Object-file output from Roc (upstream request), to replace the `--keep-temp` harvesting in
  `roc-temporal build`.
