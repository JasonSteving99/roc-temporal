## Raw hosted boundary. Apps use `Workflow` instead.
Host := [].{
	start_activity! : Str, Str, Str => U64
	start_timer! : U64 => U64
	await! : U64 => Try(Str, [ActivityErr(Str)])
	await_any! : List(U64) => U64
	log! : Str => {}
}
