import temporal.Temporal

## The contract between this project's workflows and Activities: names and types, declared once.
Api := [].{

	# ---------------------------------------------------------------- Activities

	GreetInput : { name : Str, excited : Bool }

	greet : Temporal.ActivityDef(GreetInput, Str)
	greet = Temporal.activity("greet")

	SlowGreetInput : { name : Str, ms : U64 }
	SlowGreetOutput : { greeting : Str, elapsed_ms : U64 }

	## Takes `ms` milliseconds, heartbeating; stops early if cancelled.
	slow_greet : Temporal.ActivityDef(SlowGreetInput, SlowGreetOutput)
	slow_greet = Temporal.activity("slow_greet")

	# ---------------------------------------------------------------- Workflows

	GreetingInput : { name : Str, pause_secs : U64 }

	## Greet, sleep durably, greet again.
	greeting : Temporal.WorkflowDef(GreetingInput, List(Str))
	greeting = Temporal.workflow("greeting")

	RaceInput : { timeout_secs : U64 }

	## Three slow greetings raced against a timeout. Whatever is unfinished gets cancelled.
	race : Temporal.WorkflowDef(RaceInput, List(Str))
	race = Temporal.workflow("race")
}
