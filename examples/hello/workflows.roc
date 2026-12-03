app [workflows] {
	pf: platform "../../platform/workflow/main.roc",
	api: "api/main.roc",
}

import pf.Workflow
import api.Api exposing [GreetingInput, RaceInput]

workflows : List(Workflow.Registration)
workflows = [
	Workflow.define(Api.greeting, greeting!),
	Workflow.define(Api.race, race!),
]

greeting! : GreetingInput => Try(List(Str), [WorkflowErr(Str)])
greeting! = |input| {
	first = Workflow.execute_activity!(Api.greet, { name: input.name, excited: False })
	Workflow.sleep!(input.pause_secs)
	second = Workflow.execute_activity!(Api.greet, { name: input.name, excited: True })
	match (first, second) {
		(Ok(a), Ok(b)) => Ok([a, b])
		_ => Err(WorkflowErr("a greeting failed"))
	}
}

race! : RaceInput => Try(List(Str), [WorkflowErr(Str)])
race! = |input| {
	options = { ..Workflow.default_options, heartbeat_secs: 2 }
	var $pending = []
	for (name, ms) in [("a", 8000), ("b", 1000), ("c", 2500)] {
		$pending = $pending.append(Workflow.start_activity_with!(Api.slow_greet, { name, ms }, options))
	}
	timeout = Workflow.start_timer!(input.timeout_secs)
	var $done = []
	var $racing = True
	while $racing {
		winner = Workflow.await_any!($pending.map(Workflow.id).append(Workflow.id(timeout)))
		if winner == Workflow.id(timeout) {
			$done = $done.append("timeout")
			$racing = False
		} else {
			for handle in $pending.keep_if(|h| Workflow.id(h) == winner) {
				line = match Workflow.await!(handle) {
					Ok(out) => "${out.greeting} after ${out.elapsed_ms.to_str()}ms"
					Err(ActivityFailed(e)) => "failed: ${e}"
					Err(BadOutput(e)) => "bad output: ${e}"
				}
				$done = $done.append(line)
			}
			$pending = $pending.keep_if(|h| Workflow.id(h) != winner)
			$racing = !$pending.is_empty()
		}
	}
	# Returning with Activities still pending cancels them; the workflow closes only once
	# they have stopped.
	Ok($done)
}
