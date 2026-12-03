app [activities] {
	pf: platform "../../platform/activity/main.roc",
	api: "api/main.roc",
}

import pf.Activity
import api.Api exposing [GreetInput, SlowGreetInput, SlowGreetOutput]

activities : List(Activity.Registration)
activities = [
	Activity.implement(Api.greet, greet!),
	Activity.implement(Api.slow_greet, slow_greet!),
]

greet! : GreetInput => Try(Str, [ActivityErr(Str)])
greet! = |input| {
	Activity.log!("greeting ${input.name} (attempt ${Activity.attempt!({}).to_str()})")
	Ok(if input.excited "Hello, ${input.name}!" else "Hello, ${input.name}.")
}

slow_greet! : SlowGreetInput => Try(SlowGreetOutput, [ActivityErr(Str)])
slow_greet! = |input| {
	var $elapsed = 0
	var $cancelled = False
	while $elapsed < input.ms and !$cancelled {
		Activity.sleep_ms!(100)
		$elapsed = $elapsed + 100
		Activity.heartbeat!("${$elapsed.to_str()}ms of ${input.ms.to_str()}ms")
		$cancelled = Activity.is_cancelled!({})
	}
	if $cancelled {
		Activity.log!("slow_greet(${input.name}) cancelled after ${$elapsed.to_str()}ms")
		Err(ActivityErr("cancelled"))
	} else {
		Ok({ greeting: "Hello, ${input.name}", elapsed_ms: $elapsed })
	}
}
