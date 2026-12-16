package redis

import (
	"strings"
	"testing"
	"time"
)

func TestCommandStatsName(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "SET", args: []string{"key", "value"}, want: "set"},
		{name: "CONFIG", args: []string{"GET", "port"}, want: "config|get"},
		{name: "client", args: []string{"SETINFO", "lib-name", "x"}, want: "client|setinfo"},
		{name: "COMMAND", args: []string{"DOCS"}, want: "command|docs"},
		{name: "CLIENT", args: []string{"NOTREAL"}, want: "client"},
		{name: "GET", want: "get"},
		{name: "", want: ""},
	}

	for _, test := range tests {
		t.Run(test.name+" "+strings.Join(test.args, " "), func(t *testing.T) {
			args := make([][]byte, len(test.args))
			for i, arg := range test.args {
				args[i] = []byte(arg)
			}
			if got := CommandStatsName(test.name, args); got != test.want {
				t.Fatalf("CommandStatsName() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestRuntimeStatsCommandStats(t *testing.T) {
	stats := NewRuntimeStats(time.Now(), "run-id")
	stats.OnCommandCall("set", 10, false)
	stats.OnCommandCall("set", 30, false)
	stats.OnCommandCall("get", 5, true)
	stats.OnCommandRejected("get")

	snap := stats.Snapshot(time.Now())
	got := snap.CommandStats
	if len(got) != 2 {
		t.Fatalf("command stats = %#v, want 2 entries", got)
	}
	if got[0].Name != "get" || got[1].Name != "set" {
		t.Fatalf("command stats order = %#v, want get then set", got)
	}

	wantGet := CommandStats{Name: "get", Calls: 1, Usec: 5, RejectedCalls: 1, FailedCalls: 1}
	if got[0] != wantGet {
		t.Fatalf("get stats = %#v, want %#v", got[0], wantGet)
	}
	wantSet := CommandStats{Name: "set", Calls: 2, Usec: 40}
	if got[1] != wantSet {
		t.Fatalf("set stats = %#v, want %#v", got[1], wantSet)
	}
}

func TestRuntimeStatsCommandStatsEmpty(t *testing.T) {
	stats := NewRuntimeStats(time.Now(), "run-id")
	if got := stats.GetCommandStats(); len(got) != 0 {
		t.Fatalf("empty command stats = %#v, want none", got)
	}
}

func TestRuntimeStatsKeyspace(t *testing.T) {
	stats := NewRuntimeStats(time.Now(), "run-id")
	stats.OnKeyspaceHit()
	stats.OnKeyspaceHit()
	stats.OnKeyspaceMiss()

	snap := stats.Snapshot(time.Now())
	if snap.KeyspaceHits != 2 {
		t.Fatalf("keyspace hits = %d, want 2", snap.KeyspaceHits)
	}
	if snap.KeyspaceMisses != 1 {
		t.Fatalf("keyspace misses = %d, want 1", snap.KeyspaceMisses)
	}
}
