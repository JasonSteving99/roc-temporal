## Raw hosted boundary. Apps use `Activity` instead.
Host := [].{
	log! : Str => {}
	sleep_ms! : U64 => {}
	heartbeat! : Str => {}
	is_cancelled! : {} => Bool
	attempt! : {} => U64
}
