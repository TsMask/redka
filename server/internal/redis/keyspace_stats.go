package redis

// RecordKeyspaceHit records a successful key lookup for the current connection.
func RecordKeyspaceHit(w Writer) {
	if stats := GetRuntimeStats(w); stats != nil {
		stats.OnKeyspaceHit()
	}
}

// RecordKeyspaceMiss records a failed key lookup for the current connection.
func RecordKeyspaceMiss(w Writer) {
	if stats := GetRuntimeStats(w); stats != nil {
		stats.OnKeyspaceMiss()
	}
}

// RecordKeyspaceHits records n successful key lookups.
func RecordKeyspaceHits(w Writer, n int) {
	if stats := GetRuntimeStats(w); stats != nil {
		for ; n > 0; n-- {
			stats.OnKeyspaceHit()
		}
	}
}

// RecordKeyspaceMisses records n failed key lookups.
func RecordKeyspaceMisses(w Writer, n int) {
	if stats := GetRuntimeStats(w); stats != nil {
		for ; n > 0; n-- {
			stats.OnKeyspaceMiss()
		}
	}
}
