import Host

## Activities: where side effects live. Unlike workflow code, nothing here needs to be
## deterministic, and a failed Activity is retried by Temporal according to its options.
Activity := [].{

	## Matches `Temporal.ActivityDef` from the `temporal` package (structurally).
	ActivityDef(i, o) : {
		activity_name : Str,
		encode_input : i -> Str,
		decode_input : Str -> Try(i, [InvalidJson(Str)]),
		encode_output : o -> Str,
		decode_output : Str -> Try(o, [InvalidJson(Str)]),
	}

	## An Activity implementation, ready to register. Make one with `implement`.
	Registration :: { reg_name : Str, run! : Str => Try(Str, Str) }

	## Register `run!` as the implementation of an Activity definition. The compiler checks that
	## `run!` takes the definition's input type and returns its output type.
	## Return `Err(ActivityErr(message))` to fail this attempt (Temporal retries it).
	implement : ActivityDef(i, o), (i => Try(o, [ActivityErr(Str)])) -> Registration
	implement = |def, run!|
		Registration.{
			reg_name: def.activity_name,
			run!: |json|
				match (def.decode_input)(json) {
					Ok(input) =>
						match run!(input) {
							Ok(output) => Ok((def.encode_output)(output))
							Err(ActivityErr(msg)) => Err(msg)
						}
					Err(InvalidJson(e)) => Err("${def.activity_name}: input is not valid (${e}): ${json}")
				},
		}

	registered_name : Registration -> Str
	registered_name = |r| r.reg_name

	run_registered! : List(Registration), Str, Str => Try(Str, Str)
	run_registered! = |regs, wanted, json|
		match regs.keep_if(|r| r.reg_name == wanted).first() {
			Ok(r) => (r.run!)(json)
			Err(_) => Err("no activity named ${wanted} is registered")
		}

	# ------------------------------------------------------------ Activity context

	log! : Str => {}
	log! = |msg| Host.log!(msg)

	## Block this Activity (real time, not a durable timer).
	sleep_ms! : U64 => {}
	sleep_ms! = |ms| Host.sleep_ms!(ms)

	## Report progress. Heartbeats are also how a running Activity learns it was cancelled.
	heartbeat! : Str => {}
	heartbeat! = |details| Host.heartbeat!(details)

	## True once the workflow (or server) has asked this Activity to stop.
	is_cancelled! : {} => Bool
	is_cancelled! = |{}| Host.is_cancelled!({})

	## Which attempt this is, starting at 1.
	attempt! : {} => U64
	attempt! = |{}| Host.attempt!({})
}
