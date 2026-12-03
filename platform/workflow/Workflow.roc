import Host

## Temporal workflow primitives.
##
## This platform has no network, file, clock or randomness access: everything a workflow does
## goes through these functions, so workflow code is replay-safe by construction. Side effects
## belong in Activities (the `activity` platform).
Workflow := [].{

	# ------------------------------------------------------------ defining workflows

	## Matches `Temporal.WorkflowDef` from the `temporal` package (structurally).
	WorkflowDef(i, o) : {
		workflow_name : Str,
		encode_input : i -> Str,
		decode_input : Str -> Try(i, [InvalidJson(Str)]),
		encode_output : o -> Str,
		decode_output : Str -> Try(o, [InvalidJson(Str)]),
	}

	## A workflow implementation, ready to register. Make one with `define`.
	Registration :: { reg_name : Str, run! : Str => Try(Str, Str) }

	## Register `run!` as the implementation of a workflow definition. The compiler checks that
	## `run!` takes the definition's input type and returns its output type.
	## Return `Err(WorkflowErr(message))` to fail the workflow.
	define : WorkflowDef(i, o), (i => Try(o, [WorkflowErr(Str)])) -> Registration
	define = |def, run!|
		Registration.{
			reg_name: def.workflow_name,
			run!: |json|
				match (def.decode_input)(json) {
					Ok(input) =>
						match run!(input) {
							Ok(output) => Ok((def.encode_output)(output))
							Err(WorkflowErr(msg)) => Err(msg)
						}
					Err(InvalidJson(e)) => Err("${def.workflow_name}: input is not valid (${e}): ${json}")
				},
		}

	registered_name : Registration -> Str
	registered_name = |r| r.reg_name

	run_registered! : List(Registration), Str, Str => Try(Str, Str)
	run_registered! = |regs, wanted, json|
		match regs.keep_if(|r| r.reg_name == wanted).first() {
			Ok(r) => (r.run!)(json)
			Err(_) => Err("no workflow named ${wanted} is registered")
		}

	# ------------------------------------------------------------ Activities

	## Matches `Temporal.ActivityDef` from the `temporal` package (structurally).
	ActivityDef(i, o) : {
		activity_name : Str,
		encode_input : i -> Str,
		decode_input : Str -> Try(i, [InvalidJson(Str)]),
		encode_output : o -> Str,
		decode_output : Str -> Try(o, [InvalidJson(Str)]),
	}

	## Per-call Activity options. 0 means "not set" (server/SDK default).
	## A running Activity only learns it was cancelled through a heartbeat, so long-running
	## Activities that should stop on cancellation need `heartbeat_secs` and must heartbeat.
	ActivityOptions : {
		start_to_close_secs : U64,
		schedule_to_close_secs : U64,
		heartbeat_secs : U64,
		max_attempts : U64,
	}

	## 60s start-to-close, 10s heartbeat timeout, unlimited retries.
	default_options : ActivityOptions
	default_options = { start_to_close_secs: 60, schedule_to_close_secs: 0, heartbeat_secs: 10, max_attempts: 0 }

	## Something started by the workflow (an Activity or a timer) that resolves to an `a`.
	## Opaque: only `start_activity!`, `start_activity_with!` and `start_timer!` make one.
	Handle(a) :: { handle_id : U64, decode : Str -> Try(a, [InvalidJson(Str)]) }

	## Schedule an Activity with `default_options` and return its handle immediately.
	start_activity! : ActivityDef(i, o), i => Handle(o)
	start_activity! = |def, input| Workflow.start_activity_with!(def, input, Workflow.default_options)

	## Schedule an Activity with explicit options and return its handle immediately.
	start_activity_with! : ActivityDef(i, o), i, ActivityOptions => Handle(o)
	start_activity_with! = |def, input, options| {
		new_id = Host.start_activity!(def.activity_name, (def.encode_input)(input), Json.to_str(options))
		Handle.{ handle_id: new_id, decode: def.decode_output }
	}

	## Start an Activity and wait for its result.
	execute_activity! : ActivityDef(i, o), i => Try(o, [ActivityFailed(Str), BadOutput(Str)])
	execute_activity! = |def, input| Workflow.await!(Workflow.start_activity!(def, input))

	## Start an Activity with explicit options and wait for its result.
	execute_activity_with! : ActivityDef(i, o), i, ActivityOptions => Try(o, [ActivityFailed(Str), BadOutput(Str)])
	execute_activity_with! = |def, input, options| Workflow.await!(Workflow.start_activity_with!(def, input, options))

	# ------------------------------------------------------------ timers and waiting

	## Start a durable timer and return its handle immediately.
	start_timer! : U64 => Handle({})
	start_timer! = |secs| {
		new_id = Host.start_timer!(secs)
		Handle.{ handle_id: new_id, decode: |_| Ok({}) }
	}

	## Durable sleep: survives worker restarts.
	sleep! : U64 => {}
	sleep! = |secs| {
		_ = Workflow.await!(Workflow.start_timer!(secs))
		{}
	}

	## Wait until the handle resolves. This is where the workflow can be durably paused.
	await! : Handle(a) => Try(a, [ActivityFailed(Str), BadOutput(Str)])
	await! = |handle|
		match Host.await!(handle.handle_id) {
			Ok(json) =>
				match (handle.decode)(json) {
					Ok(value) => Ok(value)
					Err(InvalidJson(e)) => Err(BadOutput("${e}: ${json}"))
				}
			Err(ActivityErr(e)) => Err(ActivityFailed(e))
		}

	## The untyped ID of a handle, to race handles of different types with `await_any!`.
	id : Handle(a) -> U64
	id = |handle| handle.handle_id

	## Wait until any of the handles resolves and return the winner's ID; then `await!` the
	## winning handle for its typed result (returns immediately). If several resolve in the same
	## workflow task, the first in list order wins, deterministically.
	await_any! : List(U64) => U64
	await_any! = |ids| Host.await_any!(ids)

	## When a workflow returns, fails or crashes, every handle it never awaited is cancelled, and
	## the workflow waits for those cancellations before it closes.

	# ------------------------------------------------------------ misc

	## Log a line from the worker. Not repeated during replay.
	log! : Str => {}
	log! = |msg| Host.log!(msg)
}
