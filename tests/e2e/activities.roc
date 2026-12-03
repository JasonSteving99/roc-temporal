app [activities] {
	pf: platform "../../platform/activity/main.roc",
	api: "api/main.roc",
}

import pf.Activity
import api.Api exposing [GreetInput, SlowGreetInput, SlowGreetOutput, FlakyInput]

activities : List(Activity.Registration)
activities = [
	Activity.implement(Api.greet, greet!),
	Activity.implement(Api.slow_greet, slow_greet!),
	Activity.implement(Api.flaky, flaky!),
]

greet! : GreetInput => Try(Str, [ActivityErr(Str)])
greet! = |input| {
	Activity.log!("EXEC greet ${input.name} attempt ${Activity.attempt!({}).to_str()}")
	Ok(if input.excited "Hello, ${input.name}!" else "Hello, ${input.name}.")
}

slow_greet! : SlowGreetInput => Try(SlowGreetOutput, [ActivityErr(Str)])
slow_greet! = |input| {
	var $elapsed = 0
	var $cancelled = False
	while $elapsed < input.ms and !$cancelled {
		Activity.sleep_ms!(100)
		$elapsed = $elapsed + 100
		Activity.heartbeat!("${$elapsed.to_str()}ms")
		$cancelled = Activity.is_cancelled!({})
	}
	if $cancelled {
		Activity.log!("CANCELLED slow_greet ${input.name} after ${$elapsed.to_str()}ms")
		Err(ActivityErr("cancelled"))
	} else {
		Ok({ greeting: "Hello, ${input.name}", elapsed_ms: $elapsed })
	}
}

flaky! : FlakyInput => Try(Str, [ActivityErr(Str)])
flaky! = |input| {
	attempt = Activity.attempt!({})
	if attempt <= input.fail_attempts {
		crash "flaky crashes on attempt ${attempt.to_str()}"
	} else {
		Ok("recovered on attempt ${attempt.to_str()}")
	}
}
