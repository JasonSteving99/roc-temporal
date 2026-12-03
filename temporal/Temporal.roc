## Typed definitions of Temporal Activities and Workflows.
##
## Declare each Activity and Workflow once, in a package that both your workflow app and your
## activity app import:
##
## ```roc
## GreetInput : { name : Str }
## greet : Temporal.ActivityDef(GreetInput, Str)
## greet = Temporal.activity("greet")
## ```
##
## Inputs and outputs cross Temporal as JSON (Roc's builtin `Json`), so any type `Json` can encode
## and parse works: records, lists, strings, numbers, booleans, tag unions.
Temporal := [].{

	## An Activity named `activity_name` that takes an `i` and returns an `o`.
	ActivityDef(i, o) : {
		activity_name : Str,
		encode_input : i -> Str,
		decode_input : Str -> Try(i, [InvalidJson(Str)]),
		encode_output : o -> Str,
		decode_output : Str -> Try(o, [InvalidJson(Str)]),
	}

	## A Workflow named `workflow_name` that takes an `i` and returns an `o`.
	WorkflowDef(i, o) : {
		workflow_name : Str,
		encode_input : i -> Str,
		decode_input : Str -> Try(i, [InvalidJson(Str)]),
		encode_output : o -> Str,
		decode_output : Str -> Try(o, [InvalidJson(Str)]),
	}

	## Define an Activity. The name is what Temporal (and the UI) calls it.
	activity : Str -> ActivityDef(i, o)
		where [i.Json.Encodable([]), i.Json.Parseable([InvalidJson(Str)]), o.Json.Encodable([]), o.Json.Parseable([InvalidJson(Str)])]
	activity = |name| {
		activity_name: name,
		encode_input: |v| Json.to_str(v),
		decode_input: |s| Json.parse(s),
		encode_output: |v| Json.to_str(v),
		decode_output: |s| Json.parse(s),
	}

	## Define a Workflow. The name is the workflow type you start it by.
	workflow : Str -> WorkflowDef(i, o)
		where [i.Json.Encodable([]), i.Json.Parseable([InvalidJson(Str)]), o.Json.Encodable([]), o.Json.Parseable([InvalidJson(Str)])]
	workflow = |name| {
		workflow_name: name,
		encode_input: |v| Json.to_str(v),
		decode_input: |s| Json.parse(s),
		encode_output: |v| Json.to_str(v),
		decode_output: |s| Json.parse(s),
	}
}
