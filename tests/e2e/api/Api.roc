import temporal.Temporal

## Definitions for the end-to-end test suite (tests/e2e.sh).
Api := [].{

	GreetInput : { name : Str, excited : Bool }
	greet : Temporal.ActivityDef(GreetInput, Str)
	greet = Temporal.activity("greet")

	SlowGreetInput : { name : Str, ms : U64 }
	SlowGreetOutput : { greeting : Str, elapsed_ms : U64 }
	slow_greet : Temporal.ActivityDef(SlowGreetInput, SlowGreetOutput)
	slow_greet = Temporal.activity("slow_greet")

	FlakyInput : { fail_attempts : U64 }
	flaky : Temporal.ActivityDef(FlakyInput, Str)
	flaky = Temporal.activity("flaky")

	GreetingInput : { name : Str, pause_secs : U64 }
	greeting : Temporal.WorkflowDef(GreetingInput, List(Str))
	greeting = Temporal.workflow("greeting")

	RaceInput : { timeout_secs : U64 }
	race : Temporal.WorkflowDef(RaceInput, List(Str))
	race = Temporal.workflow("race")

	## Crashes immediately.
	crash_now : Temporal.WorkflowDef({}, Str)
	crash_now = Temporal.workflow("crash")

	## Starts a long Activity and a timer, waits 1s, then crashes.
	crash_pending : Temporal.WorkflowDef({}, Str)
	crash_pending = Temporal.workflow("crash_pending")

	## Calls an Activity that crashes on its first attempt.
	retry : Temporal.WorkflowDef({}, Str)
	retry = Temporal.workflow("retry")

	## Fails deliberately with Err(WorkflowErr(...)).
	fail : Temporal.WorkflowDef({ reason : Str }, Str)
	fail = Temporal.workflow("fail")
}
