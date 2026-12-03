platform ""
	requires {
		activities : List(Activity.Registration),
	}
	exposes [Activity]
	packages {}
	provides {
		"roc_activity_run": run_for_host!,
		"roc_activity_names_json": names_json_for_host,
	}
	hosted {
		"roc_ta_log": Host.log!,
		"roc_ta_sleep_ms": Host.sleep_ms!,
		"roc_ta_heartbeat": Host.heartbeat!,
		"roc_ta_is_cancelled": Host.is_cancelled!,
		"roc_ta_attempt": Host.attempt!,
	}
	targets: {
		inputs_dir: "targets/",
		arm64mac: { inputs: ["libhost.a", app] },
		x64mac: { inputs: ["libhost.a", app] },
		arm64linux: { inputs: ["libhost.a", app] },
		x64linux: { inputs: ["libhost.a", app] },
	}

import Activity
import Host

## Run the registered Activity `name` on JSON `input`. Ok = JSON output, Err = failure message.
run_for_host! : Str, Str => Try(Str, Str)
run_for_host! = |name, input| Activity.run_registered!(activities, name, input)

## The Activity names this app registers, as a JSON list.
names_json_for_host : {} -> Str
names_json_for_host = |{}| Json.to_str(activities.map(Activity.registered_name))
