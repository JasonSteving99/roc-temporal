platform ""
	requires {
		workflows : List(Workflow.Registration),
	}
	exposes [Workflow]
	packages {}
	provides {
		"roc_workflow_run": run_for_host!,
		"roc_workflow_names_json": names_json_for_host,
	}
	hosted {
		"roc_tw_start_activity": Host.start_activity!,
		"roc_tw_start_timer": Host.start_timer!,
		"roc_tw_await": Host.await!,
		"roc_tw_await_any": Host.await_any!,
		"roc_tw_log": Host.log!,
	}
	targets: {
		inputs_dir: "targets/",
		arm64mac: { inputs: ["libhost.a", app] },
		x64mac: { inputs: ["libhost.a", app] },
		arm64linux: { inputs: ["libhost.a", app] },
		x64linux: { inputs: ["libhost.a", app] },
	}

import Workflow
import Host

## Run the registered workflow `name` on JSON `input`. Ok = JSON output, Err = failure message.
run_for_host! : Str, Str => Try(Str, Str)
run_for_host! = |name, input| Workflow.run_registered!(workflows, name, input)

## The workflow type names this app registers, as a JSON list.
names_json_for_host : {} -> Str
names_json_for_host = |{}| Json.to_str(workflows.map(Workflow.registered_name))
